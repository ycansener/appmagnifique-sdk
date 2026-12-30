# AppMagnifique C# SDK 0.4.0

.NET 8+, no runtime NuGet dependencies. From this folder:

```sh
dotnet run --project tests --configuration Release
dotnet pack src/AppMagnifique.Sdk --configuration Release --output dist
```

Reference `AppMagnifique.Sdk` version `0.4.0` using the generated `dist` directory
as a local NuGet source, or use a `ProjectReference`. Not yet published to NuGet.

**Breaking change:** `EmitAsync` buffers by default and returns a queued
acknowledgment (`EventId`, `Queued == true`), not an ingestion receipt.

```csharp
using AppMagnifique.Sdk;

await using var client = new Client(new ClientOptions
{
    BaseUrl = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_BASE_URL")!,
    Secret = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_SECRET")!,
    ClientId = "my-service",
    ClientPublicKey = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_CLIENT_PUBLIC_KEY")!,
    DistroId = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_DISTRO_ID")!
});
var ack = await client.EmitAsync("request.completed",
    new Dictionary<string, object?> { ["duration_ms"] = 42 });
Console.WriteLine($"{ack.EventId}: queued={ack.Queued}");
await client.FlushAsync();
// DisposeAsync performs a final flush and stops the worker; failures can throw.
```

To request the old immediate single-event behavior:

```csharp
var receipt = await client.EmitAsync("request.completed", payload,
    sendImmediately: true);
Console.WriteLine($"{receipt.Id}: {receipt.ReceivedAt}");
```

`sendImmediately` is an optional trailing argument after the existing timestamp
and cancellation token, preserving positional compatibility. Immediate sends
never automatically retry. The optional timestamp is a `DateTimeOffset`,
defaulting to current UTC. No project selector is needed: the bearer secret
selects the project. `ClientOptions.Project` only selects the legacy single-event
route for immediate sends; batches always use `/v1/telemetry/batch`, under any
base-URL path prefix.

## Client status

```csharp
var status = await client.CheckClientStatusAsync(cancellationToken: token);
var other = await client.CheckClientStatusAsync("another-client", token);
if (status.Status == ClientState.Banned) Console.WriteLine($"Blocked: {status.ClientId}");
```

Returns a `ClientStatus` record with `ClientId` and `Status`, where `ClientState`
is `Allowed`, `Banned`, or `NotFound`. Omit the ID to use the configured one;
use an open client. Valid 403/404 status replies are results, not exceptions.
A first-time client's `NotFound` does not prevent ingestion.
Lookup IDs do not require `AllowClientIdOverrides` and never change the default.
Checks are explicit and leave queued events unchanged.
Other HTTP failures throw `ApiException`; invalid replies throw
`TransportException`. Caller cancellation preserves `OperationCanceledException`.
See the [shared status contract](../README.md#client-status-checks-unreleased).

## Buffering and failures

For trusted server-side user attribution, enable `AllowClientIdOverrides` in
`ClientOptions` and pass `clientId: "my-service:user:account-id"` to `EmitAsync`.
The optional trailing argument applies only to that event, including buffered
events and disk recovery; it never mutates the client's default ID. Overrides
are trimmed and validated against the same 1–256-character limit. Leave the
option disabled (the default) to retain fixed-client-ID validation, including
when loading an outbox. Derive user IDs on the server, not from browser input.

Defaults: `MaxPending = 1000`, `BatchSize = 100` (1–100),
`FlushInterval = TimeSpan.FromSeconds(5)` (positive),
`RetryInitialBackoff = TimeSpan.FromSeconds(1)`, and
`RetryMaxBackoff = TimeSpan.FromSeconds(60)` (positive, at least initial, at most
60 seconds). Count/interval trigger background flushes with capped exponential
retry backoff after failures. Optional `ErrorHandler` runs asynchronously;
`LastError` also makes failures observable without a callback. `PendingCount`
reports queued events.

Enqueue assigns a stable UUID and snapshots the payload's JSON, including nested
values. A full queue throws `QueueFullException`, never silently dropping events.
Full UTF-8 batch bodies, including envelope and all event metadata, are limited
to 256 KiB and 100 events. Oversized individual events fail locally; batches
split by both bytes and count.

The complete HTTP 200 ordered `results` receipt is validated before removing
any event. Successful and permanently rejected 400/403/409 events are removed.
Rejections throw `BatchException` with event ID/status (or `AggregateException`
for multiple failures), not raw server text. Transport failures, HTTP 429/5xx,
and invalid receipts retain stable events for retry. Replaying the same ID and
contents returns the original receipt; different contents conflict.

`FlushAsync` drains with one attempt per batch and stops at the first failed
batch, rather than retrying indefinitely. Only one send/flush is active at a
time. `CloseAsync`, `Dispose`, and `DisposeAsync` reject new emits, stop the
worker, and attempt a final graceful flush. They surface errors and leave the
worker stopped even on failure. Memory-only pending events cannot survive
process exit; use a disk outbox for recovery.

## Optional disk outbox

Set `OutboxDirectory` to a **dedicated directory exclusively used by one SDK
client/process**. Sharing is unsupported. Each queued event is synchronously
written and file-synced as UTF-8 JSON, atomically renamed to `event_id.json`,
before returning the queued acknowledgment. Records contain event metadata,
not the bearer secret. File synchronization/atomic rename do not guarantee
power-loss durability of directory metadata on every filesystem.

Construction validates and loads saved event records for replay. Malformed,
mismatched-client, or excessive records fail clearly without deletion. Only
acknowledged or permanently rejected event files are deleted; unrelated files
are untouched. Protect the directory because payloads may contain sensitive data.

## HTTPS and validation

`DistroId` is required, trimmed, and limited to 1–256 characters. `Timeout`
defaults to 10 seconds per request. Caller cancellation tokens are honored.
`ApiException.StatusCode` and `TransportException` expose sanitized errors.
Redirects are disabled for standard handlers.

The SDK owns an optional supplied `HttpMessageHandler`. Custom private-CA trust
must use a verified certificate chain policy, never a callback accepting every
certificate. Keep the handler alive until client shutdown. The console suite
needs no test framework dependencies and fails with a nonzero exit code.
The real-server HTTPS integration case enqueues and explicitly flushes.
