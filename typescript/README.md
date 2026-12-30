# AppMagnifique TypeScript SDK

Node.js 22+, no runtime dependencies. Build from this folder:

```sh
npm ci
npm test
npm pack
```

Install the generated archive in your app with `npm install /path/to/archive.tgz`.
Both JavaScript ESM and TypeScript declarations are included.

```typescript
import { Client, APIError, BatchRejectedError, QueueError, TransportError } from "@appmagnifique/sdk";

const client = new Client({
  baseUrl: process.env.APPMAGNIFIQUE_BASE_URL!,
  secret: process.env.APPMAGNIFIQUE_SECRET!,
  clientId: "my-service",
  clientPublicKey: process.env.APPMAGNIFIQUE_CLIENT_PUBLIC_KEY!,
  distroId: process.env.APPMAGNIFIQUE_DISTRO_ID!,
});
try {
  const ack = await client.emit("request.completed", { duration_ms: 42, status: 200 });
  console.log(ack.event_id, ack.queued); // Local acceptance, not a server receipt.
  for (const receipt of await client.flush()) {
    console.log(receipt.event_id, receipt.id, receipt.received_at);
  }
  await client.close();
} catch (error) {
  if (error instanceof BatchRejectedError) console.error("Permanent rejects:", error.rejections);
  else if (error instanceof APIError) console.error("Request rejected:", error.status);
  else if (error instanceof TransportError) console.error("Retry pending IDs with flush later.");
  else if (error instanceof QueueError) console.error(error.message);
  else throw error;
}
```

The third `emit` argument accepts `{ timestamp?: Date, sendImmediately?: boolean, clientId?: string }`;
the previous `Date` argument remains supported, with options as the fourth argument.
`timeoutMs` defaults to 10000.
For private CAs configure Node's `NODE_EXTRA_CA_CERTS` before starting the process.
An optional `fetch` implementation supports testing/verified custom transports.
Never set `NODE_TLS_REJECT_UNAUTHORIZED=0`. Requests never redirect.

No project ID or name is needed: the secret selects the project. The optional
`project` option selects the legacy endpoint **only for immediate emits**.
`distroId` is required, is trimmed, and must contain 1-256 characters.

For per-event identity, set `allowClientIdOverrides: true` on the client and
call `client.emit("page.viewed", {}, { clientId: "landing:anonymous:uuid" })`.
Overrides are disabled by default and validated against the same trimmed
1-256-character limit. Each event captures its own ID without mutating the
default, including immediate sends, buffered batches, and disk recovery.
Anonymous browser IDs are untrusted analytics metadata, not authentication.
Validate and namespace them in your server collector; never expose SDK secrets.

## Client status

```typescript
const status = await client.checkClientStatus(); // Configured ID; use before close().
const other = await client.checkClientStatus("another-client");
if (status.status === "banned") console.log("Blocked:", status.client_id);
```

The exported `ClientStatus` interface contains `client_id` and a literal-union
`status`: `"allowed" | "banned" | "not_found"`. Valid 403/404 status replies are
results, not exceptions. A first-time client's `not_found` does not prevent
ingestion. Lookup IDs do not require `allowClientIdOverrides` and never change
the default. Checks are explicit and leave queued events unchanged.
Other HTTP failures throw `APIError`; invalid replies throw `TransportError`.
See the [shared status contract](../README.md#client-status-checks-unreleased).

## Buffering (breaking change in 0.4.0)

Default `emit` copies the payload, assigns a stable UUID `event_id`, and resolves
to `{ event_id, queued: true }`. Automatic flush occurs at `batchSize=100`
events, `flushIntervalMs=5000`, or before another event would exceed the complete
256 KiB UTF-8 batch body. `batchSize` accepts 1-100; the interval must be positive.
A single oversized event is rejected locally. `maxQueueSize=1000` bounds pending
events; overflow throws `QueueError` without dropping existing events.

`flush()` serializes operations and drains batches to `/v1/telemetry/batch`,
returning receipts with `event_id`. The complete result set is validated before
removing any events. Successes and permanent 400/403/409 rejections are removed;
rejections throw sanitized `BatchRejectedError` after draining, and are also
observable via `lastError` and optional `onError(error)`. Background failures
use those same hooks; callback exceptions are suppressed and recorded as
`QueueError`. Failed requests/receipts retain unacknowledged IDs.
`lastRejections` retains permanent rejections even if a later batch fails.
Transient transport, 429 and 5xx failures are retried automatically with capped exponential
backoff (`retryBaseMs=1000`, `retryMaxMs=60000`). Explicit flush does not sleep or
retry a failed request inside the call. Timers are unreferenced: buffering alone
does not keep Node alive. **Always await flush/close before process exit.**
Other HTTP failures pause automatic delivery until a successful explicit flush.

`await client.emit("event", {}, { sendImmediately: true })` bypasses buffering
and returns the original receipt from `/v1/telemetry` (or the optional legacy
project endpoint). It does not flush pending events or automatically retry.

`close()` / `shutdown()` drains and stops scheduling, including on failure;
failures are thrown and later emits are rejected. Close never retries
indefinitely. Memory-only pending events after failed close are lost when the
client is discarded. Handle explicit flush failures before closing to retry
with the same live client.

## Optional disk outbox

Set `outboxDirectory: "telemetry-outbox"` to persist UTF-8 `event_id.json` files
atomically (file fsync before rename) before queued acceptance. Records contain
events, not bearer credentials; protect the directory because event data may be
sensitive. Construction recovers original pending IDs and fails clearly on
malformed or over-capacity records without deleting files. Only acknowledged or
permanently rejected SDK files are deleted; unrelated filenames are ignored.
Records must use the SDK's canonical UUID filenames.

**One client/process must exclusively own each directory.** There is no
multi-process coordination. Stop the old client before reopening the directory;
a new client replays events retained after failed shutdown. Local fsync/atomic
rename is not a universal filesystem/power-loss durability guarantee.

This is a server-side SDK: never ship project secrets to browsers. The npm package
is not yet published. See the repository README for shared limits and integration tests.
