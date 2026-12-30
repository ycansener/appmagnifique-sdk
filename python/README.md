# AppMagnifique Python SDK

Python 3.11+, no runtime dependencies. From this folder:

```sh
python -m pip install .
```

```python
import os
from appmagnifique_sdk import APIError, BatchRejectedError, Client, QueueError, TransportError

client = Client(
    base_url=os.environ["APPMAGNIFIQUE_BASE_URL"],
    secret=os.environ["APPMAGNIFIQUE_SECRET"],
    client_id="my-service",
    client_public_key=os.environ["APPMAGNIFIQUE_CLIENT_PUBLIC_KEY"],
    distro_id=os.environ["APPMAGNIFIQUE_DISTRO_ID"],
)
try:
    ack = client.emit("request.completed", {"duration_ms": 42, "status": 200})
    print(ack.event_id, ack.queued)  # Local acceptance, not a server receipt.
    for receipt in client.flush():
        print(receipt.event_id, receipt.id, receipt.received_at)
    client.close()
except BatchRejectedError as error:
    print("Permanently rejected:", error.rejections)
except APIError as error:
    print("Request rejected:", error.status)
except TransportError:
    print("Pending events retain their IDs; retry flush later.")
except QueueError as error:
    print(error)
```

`emit(..., timestamp=aware_datetime)` overrides the current UTC timestamp.
`timeout=10` configures seconds. A private CA can use
`ssl_context=ssl.create_default_context(cafile="ca.pem")`; verification remains
required. Requests never redirect.

No project ID or name is needed: the secret selects the project. Supplying the
optional `project=` keyword selects the legacy endpoint **only for immediate emits**.
`distro_id` is required, is trimmed, and must contain 1-256 characters.

## Client status

```python
status = client.check_client_status()  # Configured ID; client must still be open.
other = client.check_client_status("another-client")
if status.status == "banned":
    print("Blocked:", status.client_id)
```

Returns an immutable `ClientStatus` with `client_id` and literal `status`:
`"allowed"`, `"banned"`, or `"not_found"`. Valid 403/404 status replies are
results, not exceptions. A first-time client's `not_found` does not prevent
ingestion. Checks are explicit and leave queued events unchanged.
Other HTTP failures raise `APIError`; invalid replies raise `TransportError`.
See the [shared status contract](../README.md#client-status-checks-unreleased)
for server compatibility and project/global-ban semantics.

## Buffering (breaking change in 0.4.0)

`emit` now copies the payload, assigns a stable UUID `event_id`, and returns
`QueuedAcknowledgement(event_id, queued=True)`. Automatic flush occurs at
`batch_size=100` events, `flush_interval=5` seconds, or before another event
would exceed the complete 256 KiB UTF-8 batch body. `batch_size` accepts 1-100;
the interval must be positive. A single oversized event is rejected locally.
`max_queue_size=1000` bounds pending events; overflow raises `QueueError`
without dropping existing events.

`flush()` serializes with other emits/flushes and drains batches to
`/v1/telemetry/batch`, returning receipts with `event_id`. All results are
validated before removing any records. Successes and permanent 400/403/409
rejections are removed; rejections raise a sanitized `BatchRejectedError`
after draining and are also observable via `last_error` and optional
`on_error(exception)`. Background failures use these same observability hooks.
`last_rejections` retains permanent rejections even if a later batch fails.
callback exceptions are suppressed and recorded as `QueueError`. A receipt
failure or failed request retains unacknowledged IDs. Transient transport,
429 and 5xx failures are retried by the daemon worker with capped exponential
backoff (`retry_base=1`, `retry_max=60`, seconds). Explicit `flush()` does not
sleep or retry a failed request inside the call.
Other HTTP failures pause automatic delivery until a successful explicit flush.

`emit(..., send_immediately=True)` bypasses the queue and returns the original
`Receipt` via `/v1/telemetry` (or the optional legacy project endpoint); it does
not flush pending events or automatically retry.

`close()` / `shutdown()` drains pending batches and stops the daemon worker,
even if flushing fails; the failure is raised and later emits are rejected.
Close never retries indefinitely. With memory-only buffering, pending events
after failed close are lost when the client is discarded. Use explicit flush
and handle failures before closing if retrying in the same process is needed.
The client also supports `with Client(...) as client`.

## Optional disk outbox

Set `outbox_directory="telemetry-outbox"` to write one UTF-8
`event_id.json` record atomically (file fsync before rename) **before** queued
acceptance. These files contain events, not the bearer secret; protect the
directory because payloads and client identifiers may be sensitive. Construction
recovers pending records, including their original IDs, and fails clearly on
malformed or over-capacity recovery without deleting files. Only acknowledged
or permanently rejected SDK records are deleted; unrelated filenames are ignored.
Records must use the SDK's canonical UUID filenames.

**One client/process must exclusively own each directory.** There is no
multi-process coordination. Stop the old client before reopening its directory;
use a new client to replay after failed shutdown. Local fsync/atomic rename does
not guarantee survival of every filesystem or power-loss scenario.

Development/build:

```sh
python -m pip install -e . build ruff
python -m unittest discover -s tests
ruff check .
ruff format --check .
python -m build
```

The wheel/source archive are written to `dist/`. The package is not yet published
to PyPI. See the repository README for shared limits and integration tests.
