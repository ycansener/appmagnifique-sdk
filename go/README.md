# AppMagnifique Go SDK 0.4.0

Go 1.23+, standard library only. Module:
`github.com/ycansener/appmagnifique-sdk/go`. Until release tags are published,
depend on a repository commit or use a local `replace` directive.

**Breaking change:** `Emit` now buffers by default and returns a queued
acknowledgment (`EventID`, `Queued: true`), not an ingestion receipt.

```go
client, err := appmagnifique.NewClient(appmagnifique.Options{
    BaseURL: os.Getenv("APPMAGNIFIQUE_BASE_URL"),
    Secret: os.Getenv("APPMAGNIFIQUE_SECRET"),
    ClientID: "my-service",
    ClientPublicKey: os.Getenv("APPMAGNIFIQUE_CLIENT_PUBLIC_KEY"),
    DistroID: os.Getenv("APPMAGNIFIQUE_DISTRO_ID"),
})
if err != nil { log.Fatal(err) }
ack, err := client.Emit(context.Background(), "request.completed",
    map[string]any{"duration_ms": 42}, time.Time{})
if err != nil { log.Fatal(err) }
log.Println(ack.EventID, ack.Queued)
if err := client.Flush(context.Background()); err != nil { log.Print(err) }
if err := client.Close(context.Background()); err != nil { log.Print(err) }
```

Imports: `context`, `log`, `os`, `time`, and
`appmagnifique "github.com/ycansener/appmagnifique-sdk/go"`.
A zero timestamp uses the current UTC time.

For the old single-event behavior, append the optional `SendImmediately` flag:

```go
receipt, err := client.Emit(ctx, "request.completed", payload, time.Time{}, true)
// receipt.ID and receipt.ReceivedAt are the server receipt; no automatic retry.
```

Existing four positional arguments remain valid. No project selector is needed:
the bearer secret selects the project. `Options.Project` only selects the legacy
single-event route for immediate sends; batches always use `/v1/telemetry/batch`
(under any base-URL path prefix).

## Client status

```go
status, err := client.CheckClientStatus(ctx) // Configured ID; use before Close.
if err != nil { log.Fatal(err) }
if status.Status == appmagnifique.ClientBanned { log.Println("Blocked:", status.ClientID) }
other, err := client.CheckClientStatus(ctx, "another-client")
```

Returns `ClientStatus{ClientID, Status}` with a typed `ClientState`:
`ClientAllowed`, `ClientBanned`, or `ClientNotFound`. Supply zero or one lookup
ID. Valid 403/404 status replies are results, not errors. A first-time client's
`ClientNotFound` does not prevent ingestion. Checks are explicit and leave
queued events unchanged.
Other HTTP failures return `*APIError`; invalid status replies return
`ErrClientStatus`, while transport failures return `ErrTransport`.
See the [shared status contract](../README.md#client-status-checks-unreleased).

## Buffering and failures

Defaults: `MaxPending: 1000`, `BatchSize: 100` (valid range 1–100),
`FlushInterval: 5*time.Second` (positive), `RetryInitialBackoff: time.Second`,
`RetryMaxBackoff: 60*time.Second` (positive, at least initial, at most 60 seconds).
Zero option values select defaults. Count and interval trigger background flushes.
Background failures use capped exponential backoff. `ErrorHandler func(error)`
is optional and called asynchronously; `LastError()` also exposes failures
without a callback. `Pending()` reports queued events.

Events get stable UUIDs and deep-copied JSON payloads on enqueue. Queue overflow
returns `ErrQueueFull`; no event is dropped. Full UTF-8 request bodies, including
the `{"events":[...]}` envelope and all metadata, are limited to 256 KiB.
Oversized individual events fail locally; larger batches split by bytes and count.

HTTP 200 batch receipts contain ordered `results`. The complete receipt is
validated before removing any event. Successes and permanent 400/403/409
rejections are removed; rejections return `BatchError` values (possibly joined)
with event ID/status, never raw server error text. Transport failures, HTTP
429/5xx, and invalid receipts retain events and IDs for retry. Replaying the
same ID and contents returns the original receipt; different contents conflict.

`Flush(ctx)` drains with one attempt per batch and returns at the first failed
batch, rather than retrying indefinitely. It serializes concurrent flushes.
`Close(ctx)` rejects new emits, stops the worker, then performs a final flush,
even if earlier background delivery failed. Its error is observable and the
worker stays stopped on failure. Memory-only pending events cannot survive
process exit; use a disk outbox for recovery.

## Optional disk outbox

Set `OutboxDirectory` to a **dedicated directory exclusively used by one SDK
client/process**; sharing it is unsupported. Each queued event is synchronously
written and file-synced as UTF-8 JSON, atomically renamed to `event_id.json`,
before returning the queued acknowledgment. Files contain events/metadata, not
the bearer secret. File synchronization/atomic rename do not promise power-loss
durability of directory metadata on every filesystem.

Construction loads saved event files for replay, validating contents, metadata,
and capacity. Malformed or excessive records fail clearly without deletion.
Only acknowledged or permanently rejected event records are deleted; unrelated
files are untouched. Protect the directory because event payloads may be sensitive.

## HTTPS and validation

`DistroID` is required, trimmed, and limited to 1–256 characters.
`Timeout` defaults to 10 seconds per request, in addition to the supplied context.
`APIError.Status`, `ErrTransport`, and `ErrReceipt` identify sanitized failures.
Redirects are never followed. `Transport` can supply custom verified CA roots;
never set `InsecureSkipVerify`. Keep custom transports alive until closing the
client, then close their idle connections.

From this folder:

```sh
go test -race ./...
go vet ./...
go build ./...
```

The workflow archives module source. See the repository README for the real-server
HTTPS integration runner; this SDK's integration case enqueues then explicitly flushes.
