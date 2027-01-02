import assert from "node:assert/strict";
import { mock, test } from "node:test";
import "./python-text.mjs";
const forwarded = [];
const names = [];
mock.module("@cloudflare/containers", {
  namedExports: { Container: class {}, getContainer: (_binding, name) => ({ fetch(request) {
    names.push(name);
    forwarded.push(request);
    return new Response("container response");
  } }) },
});
const { default: worker } = await import("../worker/index.ts");
const env = { SPICY_REGS_R2_URL: "https://data.example.org", MCP_GUIDE_URL: "https://example.org/mcp/" };

for (const method of ["GET", "HEAD"]) {
  test(`${method} root redirects without requiring data or starting a container`, async () => {
    const before = forwarded.length;
    const response = await worker.fetch(new Request("https://mcp.example.org/", { method }), { ...env, SPICY_REGS_R2_URL: "" });
    assert.equal(response.status, 302);
    assert.equal(response.headers.get("Location"), env.MCP_GUIDE_URL);
    assert.equal(forwarded.length, before);
  });
}
test("unset guide preserves upstream landing page", async () => {
  const request = new Request("https://mcp.example.org/");
  const response = await worker.fetch(request, { ...env, MCP_GUIDE_URL: "" });
  assert.equal(await response.text(), "container response");
  assert.equal(forwarded.at(-1), request);
});
for (const path of ["/mcp", "/mcp/", "/mcp/session", "/"]) {
  test(`POST ${path} preserves the original request`, async () => {
    const request = new Request(`https://mcp.example.org${path}`, { method: "POST", body: '{"method":"initialize"}' });
    const response = await worker.fetch(request, env);
    assert.equal(response.status, 200);
    assert.equal(forwarded.at(-1), request);
    assert.equal(request.bodyUsed, false);
  });
}
test("protocol requests still fail clearly when data is unavailable", async () => {
  const response = await worker.fetch(new Request("https://mcp.example.org/mcp"), { ...env, SPICY_REGS_R2_URL: "" });
  assert.equal(response.status, 503);
});
test("unknown routes are not redirected", async () => {
  const response = await worker.fetch(new Request("https://mcp.example.org/nope"), env);
  assert.equal(response.status, 404);
});

test("a new resolver release uses a fresh reader even with the same image", async () => {
  const pins = {
    ...env,
    SPICYENTITIES_RESOLVER_PUBLICATION_SHA256: "a".repeat(64),
    SPICYENTITIES_RESOLVER_SEAL_SHA256: "b".repeat(64),
  };
  const route = async (settings, path = "/mcp") => {
    await worker.fetch(new Request("https://mcp.example.org" + path), settings);
    return names.at(-1);
  };
  const original = await route(pins);
  assert.equal(await route(pins, "/mcp/session"), original);
  assert.notEqual(await route({ ...pins, SPICYENTITIES_RESOLVER_PUBLICATION_SHA256: "c".repeat(64) }), original);
  assert.notEqual(await route({ ...pins, SPICYENTITIES_RESOLVER_SEAL_SHA256: "d".repeat(64) }), original);
  assert.notEqual(await route(env), original);
});

for (const origin of [
  "https://govdataatlas.com",
  "https://www.govdataatlas.com",
  "https://spicygov.ai",
  "https://www.spicygov.ai",
  "https://mikewolfd.github.io",
]) {
  test(`OPTIONS /mcp allows preflight for ${origin} without waking container`, async () => {
    const before = forwarded.length;
    const response = await worker.fetch(
      new Request("https://mcp.govdataatlas.com/mcp", {
        method: "OPTIONS",
        headers: {
          Origin: origin,
          "Access-Control-Request-Method": "POST",
          "Access-Control-Request-Headers": "content-type, accept",
        },
      }),
      env,
    );
    assert.equal(response.status, 204);
    assert.equal(response.headers.get("Access-Control-Allow-Origin"), origin);
    assert.match(response.headers.get("Access-Control-Allow-Methods") ?? "", /\bPOST\b/);
    assert.match(response.headers.get("Access-Control-Allow-Methods") ?? "", /\bOPTIONS\b/);
    assert.match(response.headers.get("Access-Control-Allow-Headers") ?? "", /Content-Type/);
    assert.match(response.headers.get("Access-Control-Allow-Headers") ?? "", /Mcp-Session-Id/);
    assert.equal(response.headers.get("Vary"), "Origin");
    assert.equal(forwarded.length, before);
  });
}

test("OPTIONS /mcp derives allowed origins from SPICYREGS_DOMAIN and MCP_ALLOWED_ORIGINS", async () => {
  const customEnv = {
    ...env,
    SPICYREGS_DOMAIN: "custom.example.org",
    MCP_ALLOWED_ORIGINS: "https://preview.govdataatlas.com http://localhost:5173",
  };
  for (const origin of [
    "https://custom.example.org",
    "https://www.custom.example.org",
    "https://preview.govdataatlas.com",
    "http://localhost:5173",
  ]) {
    const response = await worker.fetch(
      new Request("https://mcp.custom.example.org/mcp", {
        method: "OPTIONS",
        headers: { Origin: origin },
      }),
      customEnv,
    );
    assert.equal(response.status, 204, `expected 204 for ${origin}`);
    assert.equal(response.headers.get("Access-Control-Allow-Origin"), origin);
  }
});

for (const origin of [
  "https://evil.example",
  "https://govdataatlas.com.evil.example",
  "http://govdataatlas.com",
  "null",
  "https://govdataatlas.com/path",
]) {
  test(`OPTIONS and POST /mcp fail closed for unlisted origin ${origin}`, async () => {
    const before = forwarded.length;
    const preflight = await worker.fetch(
      new Request("https://mcp.govdataatlas.com/mcp", {
        method: "OPTIONS",
        headers: { Origin: origin },
      }),
      env,
    );
    assert.equal(preflight.status, 403);
    assert.equal(preflight.headers.get("Access-Control-Allow-Origin"), null);
    assert.equal(forwarded.length, before);

    const post = await worker.fetch(
      new Request("https://mcp.govdataatlas.com/mcp", {
        method: "POST",
        headers: { Origin: origin, "Content-Type": "application/json" },
        body: '{"method":"initialize"}',
      }),
      env,
    );
    assert.equal(post.status, 200);
    assert.equal(post.headers.get("Access-Control-Allow-Origin"), null);
  });
}

test("OPTIONS /mcp without Origin returns 405 without ACAO or starting container", async () => {
  const before = forwarded.length;
  const response = await worker.fetch(
    new Request("https://mcp.govdataatlas.com/mcp", { method: "OPTIONS" }),
    env,
  );
  assert.equal(response.status, 405);
  assert.equal(response.headers.get("Access-Control-Allow-Origin"), null);
  assert.equal(forwarded.length, before);
});

test("POST /mcp attaches CORS headers for allowlisted origin including 503 unavailability", async () => {
  const ok = await worker.fetch(
    new Request("https://mcp.govdataatlas.com/mcp", {
      method: "POST",
      headers: { Origin: "https://govdataatlas.com", "Content-Type": "application/json" },
      body: '{"method":"initialize"}',
    }),
    env,
  );
  assert.equal(ok.status, 200);
  assert.equal(ok.headers.get("Access-Control-Allow-Origin"), "https://govdataatlas.com");
  assert.match(ok.headers.get("Access-Control-Expose-Headers") ?? "", /Mcp-Session-Id/);
  assert.equal(ok.headers.get("Vary"), "Origin");
  assert.equal(await ok.text(), "container response");

  const down = await worker.fetch(
    new Request("https://mcp.govdataatlas.com/mcp", {
      method: "POST",
      headers: { Origin: "https://govdataatlas.com", "Content-Type": "application/json" },
      body: '{"method":"initialize"}',
    }),
    { ...env, SPICY_REGS_R2_URL: "" },
  );
  assert.equal(down.status, 503);
  assert.equal(down.headers.get("Access-Control-Allow-Origin"), "https://govdataatlas.com");
  assert.equal(down.headers.get("Vary"), "Origin");
});
