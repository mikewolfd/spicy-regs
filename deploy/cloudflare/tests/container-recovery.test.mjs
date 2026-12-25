import assert from "node:assert/strict";
import { mock, test } from "node:test";
import { readFileSync } from "node:fs";
import "./python-text.mjs";

const startup = readFileSync(new URL("../start_reader.py", import.meta.url), "utf8");

class ContainerBoundary {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
  async fetch(request) {
    this.ctx.forwarded.push(request);
    return this.ctx.response;
  }
  async startAndWaitForPorts(options) {
    this.ctx.starts.push(options);
    if (this.ctx.startError) throw this.ctx.startError;
    this.ctx.container.running = true;
  }
}
mock.module("@cloudflare/containers", {
  namedExports: { Container: ContainerBoundary, getContainer: () => {} },
});
const { McpContainer } = await import("../worker/index.ts");

test("SDK entrypoint embeds the same launch owner used by the image", () => {
  assert.deepEqual(new McpContainer({}, {}).entrypoint, ["python", "-c", startup]);
});

test("resolver deployment forwards its independent pins alongside existing reader identity", () => {
  const pins = {
    SPICYENTITIES_RESOLVER_PUBLICATION_SHA256: "a".repeat(64),
    SPICYENTITIES_RESOLVER_SEAL_SHA256: "b".repeat(64),
    SPICY_REGS_FEC_RELEASE_SHA256: "sha256:" + "c".repeat(64),
    SPICY_REGS_CONSUMER_IMAGE_DIGEST: "sha256:" + "d".repeat(64),
  };
  const vars = new McpContainer({}, pins).envVars;
  for (const [key, value] of Object.entries(pins)) assert.equal(vars[key], value);
  assert.equal("SPICYENTITIES_RESOLVER_DIR" in vars, false);
});

test("container forwards optional SPICYGOV_FEC_INSIGHTS_URL cleanly and fails closed on invalid URLs", () => {
  assert.equal(new McpContainer({}, {}).envVars.SPICYGOV_FEC_INSIGHTS_URL, "");
  const custom = "https://data.spicygov.ai/spicygov/fec-insights/current.json";
  assert.equal(
    new McpContainer({}, { SPICYGOV_FEC_INSIGHTS_URL: custom }).envVars.SPICYGOV_FEC_INSIGHTS_URL,
    custom,
  );
  for (const invalid of [
    "http://data.spicygov.ai/spicygov/fec-insights/current.json",
    "http://127.0.0.1:8080/spicygov/fec-insights/current.json",
    "https://user:pass@data.spicygov.ai/spicygov/fec-insights/current.json",
    "https://@data.spicygov.ai/spicygov/fec-insights/current.json",
    "https://data.spicygov.ai/spicygov/fec-insights/current.json?token=1",
    "https://data.spicygov.ai/spicygov/fec-insights/current.json#frag",
    "https://data.spicygov.ai/spicygov/../fec-insights/current.json",
    "https://data.spicygov.ai/spicygov/%2e%2e/current.json",
    "https://data.spicygov.ai/spicygov/fec-insights/not-json",
    "not a url",
  ]) {
    assert.equal(
      new McpContainer({}, { SPICYGOV_FEC_INSIGHTS_URL: invalid }).envVars.SPICYGOV_FEC_INSIGHTS_URL,
      "",
      `expected invalid URL to fail closed: ${invalid}`,
    );
  }
});

test("container forwards allowlisted SPICYENTITIES_PUBLICATION_URL and SPICYGOV_WITNESS_PROFILES_URL and rejects other origins", () => {
  assert.equal(new McpContainer({}, {}).envVars.SPICYENTITIES_PUBLICATION_URL, "");
  assert.equal(new McpContainer({}, {}).envVars.SPICYGOV_WITNESS_PROFILES_URL, "");

  const seUrl = "https://data.spicygov.ai/spicyentities/publication.v1.json";
  const wpUrl = "https://data.spicygov.ai/congressional-tech/witness-profiles/current.json";
  assert.equal(
    new McpContainer({}, { SPICYENTITIES_PUBLICATION_URL: seUrl }).envVars.SPICYENTITIES_PUBLICATION_URL,
    seUrl,
  );
  assert.equal(
    new McpContainer({}, { SPICYGOV_WITNESS_PROFILES_URL: wpUrl }).envVars.SPICYGOV_WITNESS_PROFILES_URL,
    wpUrl,
  );

  for (const invalid of [
    "https://evil.example/spicyentities/publication.v1.json",
    "https://data.spicygov.ai.evil.example/spicyentities/publication.v1.json",
    "https://169.254.169.254/latest/meta-data.json",
    "http://data.spicygov.ai/spicyentities/publication.v1.json",
    "https://user@data.spicygov.ai/spicyentities/publication.v1.json",
    "https://data.spicygov.ai/spicyentities/../publication.v1.json",
    "https://data.spicygov.ai/spicyentities/publication.v1.json?x=1",
  ]) {
    assert.equal(
      new McpContainer({}, { SPICYENTITIES_PUBLICATION_URL: invalid }).envVars.SPICYENTITIES_PUBLICATION_URL,
      "",
      `expected invalid SpicyEntities URL to fail closed: ${invalid}`,
    );
    assert.equal(
      new McpContainer({}, { SPICYGOV_WITNESS_PROFILES_URL: invalid }).envVars.SPICYGOV_WITNESS_PROFILES_URL,
      "",
      `expected invalid witness-profiles URL to fail closed: ${invalid}`,
    );
  }
});

function scenario({ status = 500, running = true, probeError, startError } = {}) {
  const ctx = {
    forwarded: [], probes: [], resets: [], starts: [], startError,
    response: new Response("Application response must remain unread", { status }),
    container: {
      running,
      getTcpPort(port) {
        assert.equal(port, 8080);
        return { async fetch(url, options) {
          ctx.probes.push({ url, options });
          if (probeError) throw probeError;
          return new Response(null, { status: 200 });
        } };
      },
    },
    abort(message) {
      ctx.resets.push(message);
      throw new Error("object reset");
    },
  };
  const request = new Request("https://mcp.example/mcp", {
    method: "POST", body: '{"method":"tools/call"}',
  });
  return { ctx, request, instance: new McpContainer(ctx, {}) };
}

test("native port contradiction resets the object without replaying the POST", async () => {
  const { ctx, request, instance } = scenario({
    probeError: new Error("The container is not running, consider calling start()"),
  });
  await assert.rejects(instance.fetch(request), /object reset/);
  assert.deepEqual(ctx.forwarded, [request]);
  assert.equal(ctx.resets.length, 1);
  assert.equal(ctx.probes[0].options.method, "HEAD");
  assert.ok(ctx.probes[0].options.signal instanceof AbortSignal);
  assert.equal(ctx.response.bodyUsed, false);
});

test("application errors remain unchanged when the native port answers", async () => {
  const { ctx, request, instance } = scenario();
  assert.equal(await instance.fetch(request), ctx.response);
  assert.equal(ctx.response.bodyUsed, false);
  assert.equal(ctx.resets.length, 0);
});

for (const probeError of [new Error("Network connection lost"), new DOMException("timeout", "TimeoutError")]) {
  test(`other native failures do not reset: ${probeError.name} ${probeError.message}`, async () => {
    const { ctx, request, instance } = scenario({ probeError });
    assert.equal(await instance.fetch(request), ctx.response);
    assert.equal(ctx.response.bodyUsed, false);
    assert.equal(ctx.resets.length, 0);
    assert.deepEqual(ctx.forwarded, [request]);
  });
}

for (const options of [{ status: 200 }, { status: 503 }]) {
  test(`non-500 responses skip port recovery: ${JSON.stringify(options)}`, async () => {
    const { ctx, request, instance } = scenario(options);
    assert.equal(await instance.fetch(request), ctx.response);
    assert.equal(ctx.probes.length, 0);
    assert.equal(ctx.resets.length, 0);
    assert.equal(ctx.response.bodyUsed, false);
  });
}

test("refused startup returns 503 without forwarding or replaying the POST", async () => {
  const { ctx, request, instance } = scenario({
    running: false, startError: new Error("private startup diagnostic"),
  });
  const response = await instance.fetch(request);
  assert.equal(response.status, 503);
  assert.equal(await response.text(), "Reader release is not ready.");
  assert.deepEqual(ctx.forwarded, []);
  assert.equal(request.bodyUsed, false);
  assert.equal(ctx.starts.length, 1);
  assert.equal(ctx.starts[0].cancellationOptions.instanceGetTimeoutMS, 60_000);
  assert.equal(ctx.starts[0].cancellationOptions.portReadyTimeoutMS, 60_000);
  assert.equal(ctx.starts[0].cancellationOptions.abort, request.signal);
});

test("successful replacement starts once then forwards the untouched request", async () => {
  const { ctx, request, instance } = scenario({ running: false, status: 200 });
  assert.equal(await instance.fetch(request), ctx.response);
  assert.equal(ctx.starts.length, 1);
  assert.deepEqual(ctx.forwarded, [request]);
  assert.equal(request.bodyUsed, false);
  assert.equal(await instance.fetch(request), ctx.response);
  assert.equal(ctx.starts.length, 1);
});
