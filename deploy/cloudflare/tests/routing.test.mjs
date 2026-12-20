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
