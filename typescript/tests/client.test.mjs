import assert from "node:assert/strict";
import { test } from "node:test";
import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync, readdirSync, rmSync } from "node:fs";
import { join } from "node:path";
import { Client, APIError, TransportError, QueueError, BatchRejectedError } from "../dist/index.js";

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
  assert.equal((await client.emit("event", {}, { sendImmediately: true })).id, 42);
  assert.equal(request[0], "https://telemetry.example/prefix/v1/telemetry");
  assert.equal(request[1].headers.Authorization, `Bearer ${options.secret}`);
  assert.ok(!("project" in JSON.parse(request[1].body)));
});

test("encodes project and sends the complete event contract", async () => {
  let request;
  const client = new Client({ ...options, fetch: async (...args) => { request = args; return receipt(); } });
  assert.equal((await client.emit(" request.completed ", { duration_ms: 42 },
    new Date("2026-12-27T01:00:00+01:00"), { sendImmediately: true })).id, 42);
  assert.equal(request[0],
    "https://telemetry.example/prefix/v1/projects/SDK%20%2F%20caf%C3%A9%3F%23/telemetry");
  const config = request[1];
  assert.equal(config.redirect, "manual");
  assert.equal(config.method, "POST");
  assert.equal(config.headers.Authorization, `Bearer ${options.secret}`);
  const body = JSON.parse(config.body);
  assert.match(body.event_id, /^[0-9a-f-]{36}$/);
  delete body.event_id;
  assert.deepEqual(body, {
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
    await assert.rejects(client.emit("event", {}, { sendImmediately: true }), error =>
      error instanceof APIError && error.status === status && !error.message.includes(options.secret));
    assert.equal(calls, 1);
  }
});

test("transport errors and deadlines do not leak credentials", async () => {
  const failed = new Client({ ...options, fetch: async () => { throw new Error(options.secret); } });
  await assert.rejects(failed.emit("event", {}, { sendImmediately: true }), error =>
    error instanceof TransportError && !error.message.includes(options.secret));
  const slow = new Client({ ...options, timeoutMs: 5, fetch: async (_, config) =>
    new Promise((_, reject) => config.signal.addEventListener("abort", () => reject(new Error("aborted")))) });
  await assert.rejects(slow.emit("event", {}, { sendImmediately: true }), TransportError);
});

test("rejects malformed and oversized success receipts", async () => {
  for (const body of ["bad", "{}", '{"id":true,"received_at":"now"}', "x".repeat(65537)]) {
    const client = new Client({ ...options, fetch: async () => new Response(body, { status: 201 }) });
    await assert.rejects(client.emit("event", {}, { sendImmediately: true }), TransportError);
  }
});

const batchResponse = (_, config) => new Response(JSON.stringify({
  results: JSON.parse(config.body).events.map((event, index) => ({
    event_id: event.event_id, status: 201, id: index + 1, received_at: "now"
  }))
}), { status: 200 });

function queuedClient(t, overrides = {}) {
  const calls = [];
  const client = new Client({ ...options, flushIntervalMs: 3600000,
    fetch: async (...args) => { calls.push(args); return batchResponse(...args); }, ...overrides });
  t.after(async () => { try { await client.close(); } catch {} });
  return { client, calls };
}

function outbox(t) {
  const directory = join(process.cwd(), `.test-outbox-${randomUUID()}`);
  mkdirSync(directory);
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return directory;
}

test("client status checks return typed states and preserve queued events", async t => {
  for (const [status, state] of [[200, "allowed"], [403, "banned"], [404, "not_found"]]) {
    const calls = [];
    const selected = status === 200 ? "test-client" : "user /?&%+#café";
    const { client } = queuedClient(t, { fetch: async (endpoint, config) => {
      if (config.method !== "GET") return batchResponse(endpoint, config);
      calls.push([endpoint, config]);
      return new Response(JSON.stringify({ client_id: selected, status: state, error: options.secret }), { status });
    } });
    await client.emit("event", {});
    assert.deepEqual(await client.checkClientStatus(status === 200 ? undefined : ` ${selected} `),
      { client_id: selected, status: state });
    const url = new URL(calls[0][0]);
    assert.equal(url.pathname, "/prefix/v1/clients/status");
    assert.deepEqual([...url.searchParams], [["client_id", selected]]);
    assert.equal(calls[0][1].body, undefined);
    assert.equal(calls[0][1].redirect, "manual");
    assert.equal(calls[0][1].headers.Authorization, `Bearer ${options.secret}`);
    assert.equal(calls.length, 1);
    assert.equal(client.pendingCount, 1);
  }
});

test("client status rejects invalid replies, HTTP errors and local IDs without retry", async t => {
  for (const [status, body] of [[200, "bad"], [200, "null"], [200, "x".repeat(65537)],
    [200, '{"client_id":"wrong","status":"allowed"}'],
    [403, '{"client_id":"test-client","status":"allowed"}'], [404, '{"error":"Not found."}']]) {
    const { client } = queuedClient(t, { fetch: async () => new Response(body, { status }) });
    await assert.rejects(client.checkClientStatus(), TransportError);
  }
  for (const status of [301, 307, 400, 401, 429, 500]) {
    let calls = 0;
    const { client } = queuedClient(t, { fetch: async () => {
      calls++; return new Response(options.secret, { status });
    } });
    await assert.rejects(client.checkClientStatus(), error =>
      error instanceof APIError && error.status === status && !error.message.includes(options.secret));
    assert.equal(calls, 1);
  }
  const { client, calls } = queuedClient(t);
  for (const id of ["", " ", "x".repeat(257), null, 42]) {
    await assert.rejects(client.checkClientStatus(id), TypeError);
  }
  assert.equal(calls.length, 0);
  await client.close();
  await assert.rejects(client.checkClientStatus(), QueueError);
});

test("client status failures preserve transport redaction and deadlines", async t => {
  const { client } = queuedClient(t, { fetch: async () => { throw new Error(options.secret); } });
  await assert.rejects(client.checkClientStatus(), error =>
    error instanceof TransportError && !error.message.includes(options.secret));
  const { client: slow } = queuedClient(t, { timeoutMs: 5, fetch: async (_, config) =>
    new Promise((_, reject) => config.signal.addEventListener("abort", () => reject(new Error("aborted")))) });
  await assert.rejects(slow.checkClientStatus(), TransportError);
});

test("per-event client IDs require opt-in and do not mutate defaults across immediate or buffered sends", async t => {
  const { client, calls } = queuedClient(t, { allowClientIdOverrides: true,
    fetch: async (...args) => {
      calls.push(args);
      return args[0].endsWith("/batch") ? batchResponse(...args) : receipt();
    }
  });
  await Promise.all(["user-a", "user-b"].map(clientId => client.emit("event", {}, { clientId })));
  await client.emit("event", {});
  await client.flush();
  assert.deepEqual(JSON.parse(calls[0][1].body).events.map(event => event.client_id),
    ["user-a", "user-b", "test-client"]);
  await client.emit("event", {}, { clientId: " user-c ", sendImmediately: true });
  await client.emit("event", {}, { sendImmediately: true });
  assert.deepEqual(calls.slice(1).map(([, request]) => JSON.parse(request.body).client_id),
    ["user-c", "test-client"]);
  for (const clientId of ["", " ", null, 123, "x".repeat(257)]) {
    await assert.rejects(client.emit("event", {}, { clientId }), TypeError);
  }
  const fixed = queuedClient(t).client;
  await assert.rejects(fixed.emit("event", {}, { clientId: "user-a" }), TypeError);
  assert.equal(fixed.pendingCount, 0);
});

test("disk recovery preserves distinct per-event client IDs", async t => {
  const directory = outbox(t);
  const first = queuedClient(t, { allowClientIdOverrides: true, outboxDirectory: directory,
    fetch: async () => new Response("", { status: 503 }) }).client;
  await first.emit("event", {}, { clientId: "user-a" });
  await first.emit("event", {}, { clientId: "user-b" });
  await assert.rejects(first.close(), APIError);
  const { client, calls } = queuedClient(t, { allowClientIdOverrides: true, outboxDirectory: directory });
  await client.flush();
  assert.deepEqual(JSON.parse(calls[0][1].body).events.map(event => event.client_id).sort(), ["user-a", "user-b"]);
  assert.equal(readdirSync(directory).length, 0);
});

test("default queue freezes payload and batch path ignores legacy project", async t => {
  const { client, calls } = queuedClient(t);
  const payload = { nested: [1] };
  const ack = await client.emit("event", payload);
  assert.equal(ack.queued, true);
  assert.match(ack.event_id, /^[0-9a-f-]{36}$/);
  payload.nested.push(2);
  assert.equal(calls.length, 0);
  const receipts = await client.flush();
  assert.equal(receipts[0].event_id, ack.event_id);
  assert.equal(calls[0][0], "https://telemetry.example/prefix/v1/telemetry/batch");
  const event = JSON.parse(calls[0][1].body).events[0];
  assert.deepEqual(event.payload, { nested: [1] });
  assert.equal(event.event_id, ack.event_id);
  assert.equal(client.pendingCount, 0);
});

test("flush drains count-limited batches and UTF8 body size triggers early flush", async t => {
  const { client, calls } = queuedClient(t);
  for (let index = 0; index < 205; index++) await client.emit("event", {});
  await client.flush();
  assert.deepEqual(calls.map(call => JSON.parse(call[1].body).events.length), [100, 100, 5]);
  const large = queuedClient(t);
  await large.client.emit("event", { text: "é".repeat(70000) });
  await large.client.emit("event", { text: "é".repeat(70000) });
  assert.equal(large.calls.length, 1);
  await large.client.flush();
  assert.ok(large.calls.every(call => Buffer.byteLength(call[1].body, "utf8") <= 256 * 1024));
  await assert.rejects(large.client.emit("event", { text: "é".repeat(131072) }), TypeError);
});

test("single failed flush retains stable ids and reports sanitized failure", async t => {
  const calls = [], errors = [];
  let fail = true;
  const { client } = queuedClient(t, {
    onError: error => errors.push(error),
    fetch: async (...args) => {
      calls.push(args);
      if (fail) throw new Error(options.secret);
      return batchResponse(...args);
    }
  });
  const ack = await client.emit("event", {});
  await assert.rejects(client.flush(), TransportError);
  assert.equal(calls.length, 1);
  assert.equal(client.pendingCount, 1);
  assert.equal(client.lastError, errors[0]);
  assert.ok(!errors[0].message.includes(options.secret));
  fail = false;
  assert.equal((await client.flush())[0].event_id, ack.event_id);
  assert.equal(calls[0][1].body, calls[1][1].body);
});

test("all permanent rejects are removed and exposed without raw server errors", async t => {
  const errors = [];
  const directory = outbox(t);
  const { client } = queuedClient(t, {
    outboxDirectory: directory,
    onError: error => errors.push(error),
    fetch: async (_, config) => new Response(JSON.stringify({ results:
      JSON.parse(config.body).events.map((event, index) => ({
        event_id: event.event_id, status: [201, 400, 403, 409][index],
        ...(index === 0 ? { id: 1, received_at: "now" } : { error: options.secret })
      }))
    }), { status: 200 })
  });
  for (let index = 0; index < 4; index++) await client.emit("event", {});
  await assert.rejects(client.flush(), error => {
    assert.ok(error instanceof BatchRejectedError);
    assert.deepEqual(error.rejections.map(item => item.status), [400, 403, 409]);
    assert.ok(!JSON.stringify(error.rejections).includes(options.secret));
    return true;
  });
  assert.equal(client.pendingCount, 0);
  assert.deepEqual(readdirSync(directory), []);
  assert.ok(errors[0] instanceof BatchRejectedError);
});

test("permanent rejection does not prevent draining a later valid batch", async t => {
  let calls = 0;
  const { client } = queuedClient(t, { batchSize: 1, fetch: async (...args) => {
    calls++;
    const event = JSON.parse(args[1].body).events[0];
    return event.type === "valid" ? batchResponse(...args) : new Response(JSON.stringify({
      results: [{ event_id: event.event_id, status: 409, error: "conflict" }]
    }), { status: 200 });
  } });
  await client.emit("reject", {});
  await client.emit("valid", {});
  await assert.rejects(client.flush(), BatchRejectedError);
  assert.equal(calls, 2);
  assert.equal(client.pendingCount, 0);
});

test("rejections remain observable when a later batch fails", async t => {
  const { client } = queuedClient(t, { batchSize: 1, fetch: async (_, config) => {
    const event = JSON.parse(config.body).events[0];
    if (event.type === "valid") throw new Error("offline");
    return new Response(JSON.stringify({
      results: [{ event_id: event.event_id, status: 403, error: "forbidden" }]
    }), { status: 200 });
  } });
  const ack = await client.emit("reject", {});
  await client.emit("valid", {});
  await assert.rejects(client.flush(), TransportError);
  assert.equal(client.pendingCount, 1);
  assert.equal(client.lastRejections[0].event_id, ack.event_id);
  assert.equal(client.lastRejections[0].status, 403);
});

test("transient HTTP failures retain whole batches with original ids", async t => {
  for (const status of [429, 503]) {
    let fail = true;
    const calls = [];
    const { client } = queuedClient(t, { fetch: async (...args) => {
      calls.push(args);
      return fail ? new Response("unavailable", { status }) : batchResponse(...args);
    } });
    const ack = await client.emit("event", {});
    await assert.rejects(client.flush(), APIError);
    assert.equal(client.pendingCount, 1);
    assert.equal(calls.length, 1);
    fail = false;
    assert.equal((await client.flush())[0].event_id, ack.event_id);
    assert.equal(calls[0][1].body, calls[1][1].body);
  }
});

test("validate the entire receipt before removing any memory or disk records", async t => {
  const directory = outbox(t);
  let mode = 0;
  const { client } = queuedClient(t, { outboxDirectory: directory, fetch: async (_, config) => {
    const events = JSON.parse(config.body).events;
    const results = events.map(event => ({
      event_id: event.event_id, status: 201, id: 1, received_at: "now"
    }));
    if (mode === 0) results[1].event_id = "wrong";
    if (mode === 1) results.pop();
    if (mode === 2) results[1].status = 500;
    if (mode === 3) results[1].id = true;
    return new Response(JSON.stringify({ results }), { status: 200 });
  } });
  assert.equal((await client.emit("event", {})).queued, true);
  await client.emit("event", {});
  for (mode = 0; mode < 4; mode++) {
    await assert.rejects(client.flush(), TransportError);
    assert.equal(client.pendingCount, 2);
    assert.equal(readdirSync(directory).length, 2);
  }
});

test("queue overflow is explicit and immediate bypass neither drains nor queues", async t => {
  const calls = [];
  const { client } = queuedClient(t, { maxQueueSize: 1, fetch: async (...args) => {
    calls.push(args);
    return args[0].endsWith("/batch") ? batchResponse(...args) : receipt();
  } });
  await client.emit("queued", {});
  await assert.rejects(client.emit("overflow", {}), QueueError);
  assert.equal((await client.emit("immediate", {}, { sendImmediately: true })).id, 42);
  assert.equal(client.pendingCount, 1);
  assert.ok(!calls[0][0].endsWith("/batch"));
  assert.equal((await client.shutdown()).length, 1);
  assert.deepEqual(await client.close(), []);
  await assert.rejects(client.emit("closed", {}), QueueError);
  await assert.rejects(client.flush(), QueueError);
});

test("disk restart replays unchanged ids, deletes only acknowledged SDK files", async t => {
  const directory = outbox(t);
  writeFileSync(join(directory, "unrelated.json"), "keep", "utf8");
  let attempts = 0;
  const first = queuedClient(t, { outboxDirectory: directory, fetch: async () => {
    attempts++; throw new Error("offline");
  } }).client;
  const ack = await first.emit("event", { text: "café" });
  const raw = readFileSync(join(directory, `${ack.event_id}.json`), "utf8");
  assert.ok(raw.includes("café") && !raw.includes(options.secret));
  await assert.rejects(first.shutdown(), TransportError);
  assert.equal(attempts, 1);
  await assert.rejects(first.emit("closed", {}), QueueError);
  const second = queuedClient(t, { outboxDirectory: directory }).client;
  assert.equal(second.pendingCount, 1);
  assert.equal((await second.flush())[0].event_id, ack.event_id);
  assert.deepEqual(readdirSync(directory), ["unrelated.json"]);
});

test("malformed and over-capacity outboxes fail without silently deleting files", async t => {
  const directory = outbox(t);
  const filename = join(directory, `${randomUUID()}.json`);
  writeFileSync(filename, "bad", "utf8");
  assert.throws(() => new Client({ ...options, outboxDirectory: directory }), QueueError);
  assert.equal(readFileSync(filename, "utf8"), "bad");
  rmSync(filename);
  const first = queuedClient(t, { outboxDirectory: directory,
    fetch: async () => { throw new Error("offline"); } }).client;
  await first.emit("one", {});
  await first.emit("two", {});
  await assert.rejects(first.close(), TransportError);
  assert.throws(() => new Client({ ...options, outboxDirectory: directory, maxQueueSize: 1 }), QueueError);
  assert.equal(readdirSync(directory).length, 2);
});

test("automatic worker flushes by interval/count and respects capped backoff", async t => {
  for (const batchSize of [1, 100]) {
    let sent;
    const finished = new Promise(resolve => { sent = resolve; });
    const { client } = queuedClient(t, { batchSize, flushIntervalMs: 20, fetch: async (...args) => {
      const response = batchResponse(...args);
      sent();
      return response;
    } });
    await client.emit("event", {});
    let timer;
    try {
      await Promise.race([finished, new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("worker did not flush")), 2000);
      })]);
    } finally { clearTimeout(timer); }
    await client.flush();
    assert.equal(client.pendingCount, 0);
    await client.close();
  }
  let calls = 0, failed;
  const failure = new Promise(resolve => { failed = resolve; });
  const { client } = queuedClient(t, { batchSize: 1, flushIntervalMs: 10,
    retryBaseMs: 150, retryMaxMs: 150, onError: () => failed(), fetch: async () => {
      calls++;
      return new Response("unavailable", { status: 503 });
    }
  });
  await client.emit("event", {});
  let timer;
  try {
    await Promise.race([failure, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("worker did not fail")), 2000);
    })]);
  } finally { clearTimeout(timer); }
  await new Promise(resolve => setTimeout(resolve, 50));
  assert.equal(calls, 1);
  await assert.rejects(client.close(), APIError);
  assert.equal(calls, 2);
});

test("concurrent emit and flush serialize network attempts", async t => {
  const { client, calls } = queuedClient(t);
  const acknowledgements = await Promise.all(
    Array.from({ length: 20 }, () => client.emit("event", {})));
  await Promise.all(Array.from({ length: 8 }, () => client.flush()));
  assert.equal(new Set(acknowledgements.map(ack => ack.event_id)).size, 20);
  assert.equal(calls.length, 1);
  assert.equal(client.pendingCount, 0);
});

test("rejects invalid batch configuration", () => {
  for (const changes of [
    { maxQueueSize: 0 }, { maxQueueSize: true }, { batchSize: 0 }, { batchSize: 101 },
    { flushIntervalMs: 0 }, { retryBaseMs: NaN }, { retryBaseMs: 2000, retryMaxMs: 1000 },
    { onError: "bad" }
  ]) assert.throws(() => new Client({ ...options, ...changes }), TypeError);
});

test("buffer timer does not keep an otherwise idle Node process alive", () => {
  const child = spawnSync(process.execPath, ["--input-type=module", "-e", `
    import { Client } from "./dist/index.js";
    const client = new Client(${JSON.stringify(options)});
    const ack = await client.emit("event", {});
    if (!ack.queued) throw new Error("expected queued acknowledgement");
  `], { timeout: 2000, encoding: "utf8" });
  assert.equal(child.status, 0, child.stderr || String(child.error));
});

test("terminal HTTP errors pause automatic delivery until successful explicit flush", async t => {
  let calls = 0, failed;
  const failure = new Promise(resolve => { failed = resolve; });
  let fail = true;
  const { client } = queuedClient(t, { batchSize: 1, flushIntervalMs: 10,
    retryBaseMs: 10, onError: () => failed(), fetch: async (...args) => {
      calls++;
      return fail ? new Response("unauthorized", { status: 401 }) : batchResponse(...args);
    }
  });
  await client.emit("event", {});
  let timer;
  try {
    await Promise.race([failure, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("worker did not fail")), 2000);
    })]);
  } finally { clearTimeout(timer); }
  await new Promise(resolve => setTimeout(resolve, 50));
  assert.equal(calls, 1);
  fail = false;
  await client.flush();
  await client.close();
});
