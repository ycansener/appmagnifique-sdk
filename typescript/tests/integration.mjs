import assert from "node:assert/strict";
import { Client, APIError } from "../dist/index.js";

const options = {
  baseUrl: process.env.APPMAGNIFIQUE_BASE_URL,
  clientId: " test-client ",
  clientPublicKey: " PUBLIC\nKEY ",
  distroId: " test-distro ",
};
const client = new Client({ ...options, secret: "test-project-secret-only" });
assert.ok((await client.emit("sdk.integration", { language: "typescript" })).id > 0);
const rejected = new Client({ ...options, secret: "wrong-project-secret-only" });
await assert.rejects(rejected.emit("sdk.integration", {}), error =>
  error instanceof APIError && error.status === 401);
console.log("PASS TypeScript real-server HTTPS integration");
