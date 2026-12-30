import assert from "node:assert/strict";
import { Client, APIError } from "../dist/index.js";

const options = {
  baseUrl: process.env.APPMAGNIFIQUE_BASE_URL,
  clientId: " test-client ",
  clientPublicKey: " PUBLIC\nKEY ",
  distroId: " test-distro ",
};
const client = new Client({ ...options, secret: "test-project-secret-only" });
assert.equal((await client.checkClientStatus("sdk-unknown-client")).status, "not_found");
assert.equal((await client.checkClientStatus("sdk-banned-client")).status, "banned");
const ack = await client.emit("sdk.integration", { language: "typescript" });
assert.equal(ack.queued, true);
const receipts = await client.flush();
assert.equal(receipts.length, 1);
assert.ok(receipts[0].id > 0);
assert.equal(receipts[0].event_id, ack.event_id);
assert.equal((await client.checkClientStatus()).status, "allowed");
await client.close();
const rejected = new Client({ ...options, secret: "wrong-project-secret-only" });
await assert.rejects(rejected.emit("sdk.integration", {}, { sendImmediately: true }), error =>
  error instanceof APIError && error.status === 401);
console.log("PASS TypeScript real-server HTTPS integration");
