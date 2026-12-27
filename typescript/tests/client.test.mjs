import assert from "node:assert/strict";
import { test } from "node:test";
import { Client, APIError, TransportError } from "../dist/index.js";

const options = {
  baseUrl: "https://telemetry.example/prefix/",
  project: "SDK / café?#",
  secret: "test-project-secret-only",
  clientId: " test-client ",
  clientPublicKey: " PUBLIC\nKEY ",
  distroId: " test-distro "
};
const receipt = () => new Response('{"id":42,"received_at":"2026-12-27T00:00:00Z"}', { status: 201 });

test("secret alone selects the project when no legacy selector is supplied", async () => {
  let request;
  const client = new Client({ ...options, project: undefined, fetch: async (...args) => {
    request = args; return receipt();
  } });
  assert.equal((await client.emit("event", {})).id, 42);
  assert.equal(request[0], "https://telemetry.example/prefix/v1/telemetry");
  assert.equal(request[1].headers.Authorization, `Bearer ${options.secret}`);
  assert.ok(!("project" in JSON.parse(request[1].body)));
});

test("encodes project and sends the complete event contract", async () => {
  let request;
  const client = new Client({ ...options, fetch: async (...args) => { request = args; return receipt(); } });
  assert.equal((await client.emit(" request.completed ", { duration_ms: 42 },
    new Date("2026-12-27T01:00:00+01:00"))).id, 42);
  assert.equal(request[0],
    "https://telemetry.example/prefix/v1/projects/SDK%20%2F%20caf%C3%A9%3F%23/telemetry");
  const config = request[1];
  assert.equal(config.redirect, "manual");
  assert.equal(config.method, "POST");
  assert.equal(config.headers.Authorization, `Bearer ${options.secret}`);
  assert.deepEqual(JSON.parse(config.body), {
    type: "request.completed", payload: { duration_ms: 42 }, client_id: "test-client",
    client_public_key: "PUBLIC\nKEY", distro_id: "test-distro", timestamp: "2026-12-27T00:00:00.000Z"
  });
});

test("rejects invalid configuration and payload without sending", async () => {
  for (const changes of [
    { baseUrl: "http://localhost" }, { baseUrl: "https://user:secret@example.com" },
    { baseUrl: "https://example.com?q=1" }, { baseUrl: "https://example.com#x" },
    { project: "" }, { project: ".." }, { secret: "bad" }, { clientId: "" }, { clientPublicKey: "" },
    { timeoutMs: 0 }, { timeoutMs: NaN },
    { distroId: undefined }, { distroId: null }, { distroId: "" }, { distroId: "   " },
    { distroId: 42 }, { distroId: "x".repeat(257) }
  ]) assert.throws(() => new Client({ ...options, ...changes }), TypeError);
  let calls = 0;
  const client = new Client({ ...options, fetch: async () => { calls++; return receipt(); } });
  for (const payload of [null, [], { value: NaN }, { value: undefined }, { value: new Date() },
    { value: "é".repeat(256 * 1024) }]) {
    await assert.rejects(client.emit("event", payload), TypeError);
  }
  const circular = {}; circular.self = circular;
  await assert.rejects(client.emit("event", circular), TypeError);
  await assert.rejects(client.emit("", {}), TypeError);
  await assert.rejects(client.emit("event", {}, new Date(NaN)), TypeError);
  assert.equal(calls, 0);
});

test("status errors including redirects are redacted and not retried", async () => {
  for (const status of [301, 302, 307, 400, 401, 403, 413, 500]) {
    let calls = 0;
    const client = new Client({ ...options, fetch: async () => {
      calls++; return new Response(options.secret, { status });
    } });
    await assert.rejects(client.emit("event", {}), error =>
      error instanceof APIError && error.status === status && !error.message.includes(options.secret));
    assert.equal(calls, 1);
  }
});

test("transport errors and deadlines do not leak credentials", async () => {
  const failed = new Client({ ...options, fetch: async () => { throw new Error(options.secret); } });
  await assert.rejects(failed.emit("event", {}), error =>
    error instanceof TransportError && !error.message.includes(options.secret));
  const slow = new Client({ ...options, timeoutMs: 5, fetch: async (_, config) =>
    new Promise((_, reject) => config.signal.addEventListener("abort", () => reject(new Error("aborted")))) });
  await assert.rejects(slow.emit("event", {}), TransportError);
});

test("rejects malformed and oversized success receipts", async () => {
  for (const body of ["bad", "{}", '{"id":true,"received_at":"now"}', "x".repeat(65537)]) {
    const client = new Client({ ...options, fetch: async () => new Response(body, { status: 201 }) });
    await assert.rejects(client.emit("event", {}), TransportError);
  }
});
