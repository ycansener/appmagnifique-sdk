# AppMagnifique SDKs

Independent, MIT-licensed clients for [AppMagnifique](https://github.com/ycansener/appmagnifique),
the self-hosted telemetry inbox. Each language has its own source, tests, package
metadata, and build workflow.

## Get the app

Download or clone the [AppMagnifique app repository](https://github.com/ycansener/appmagnifique)
and follow its [installation and deployment instructions](https://github.com/ycansener/appmagnifique#start-locally)
to run the telemetry server locally or with Docker. The SDKs connect to your
running AppMagnifique instance; they do not include the app itself.

| Language | Folder | Runtime | Build output |
| --- | --- | --- | --- |
| Python | [python](python) | Python 3.11+ | Wheel and source distribution |
| TypeScript | [typescript](typescript) | Node.js 22+ | npm archive, JavaScript, type declarations |
| Go | [go](go) | Go 1.23+ | Go module source archive |
| C# | [csharp](csharp) | .NET 8+ | NuGet package |

The packaged SDKs are version **0.4.0**. See [CHANGELOG.md](CHANGELOG.md).
Registry publication is not configured:
build/install from source or download workflow artifacts. Package IDs do not
claim that PyPI, npm, or NuGet listings exist.

## Shared contract

Configure the server's HTTPS base URL, ingestion secret,
client ID, distro ID, and **public** key. Call `emit`/`Emit`/`EmitAsync` with an event type and
a JSON-object payload. A timezone-aware timestamp and stable event ID are generated
automatically. By default, events are buffered and sent in batches to:

```text
POST /v1/telemetry/batch
Authorization: Bearer <project-secret>
Content-Type: application/json
```

All six required fields (`type`, `payload`, `distro_id`, `client_id`, `client_public_key`,
`timestamp`) and `event_id` are sent inside an `events` array. HTTP **200** returns
ordered per-event results; status **201** includes `id` and `received_at`.
Client IDs and public keys are metadata, not verified identity;
the SDK does not sign events. Never supply a private key.

Defaults: verified HTTPS, 10-second deadline, no redirects, bounded memory
collection, flush after 100 events or 5 seconds, and retry backoff. Complete
batch bodies must fit the server's **256 KiB** UTF-8 limit.
Invalid configuration/events fail locally. Retryable failures retain events with
their original IDs; the server deduplicates them. Permanent per-event failures
are surfaced and removed rather than blocking subsequent delivery.
Error messages do not contain secrets, response bodies, or payloads.

**Breaking upgrade:** buffered emit confirms collection, not ingestion. Explicit
flush and shutdown are available. Immediate sends use `POST /v1/telemetry` and
wait for a single-event receipt instead: Python `send_immediately=True`,
TypeScript `{sendImmediately: true}`, Go a trailing `true` argument after the
timestamp, or C# `sendImmediately: true`. Clients must be upgraded to use the new
behavior; existing installed SDK versions cannot change their endpoint remotely.

Optional disk outboxes save events before confirming collection and recover them
on restart. Use a dedicated writable directory for one client/process and project;
never share it concurrently. Credentials are not written to event records.
Memory is the default to avoid filesystem requirements, but unsent events are
lost on crashes. Containers need a persistent volume for durable disk outboxes.
See each language's README for configuration and lifecycle methods.
The secret identifies the project; no project ID or name is required. The server
keeps its stable internal project ID when secrets are rotated. Configure distinct
secrets for every project.

**Upgrade note:** configure the required distro ID using `distro_id` (Python),
`distroId` (TypeScript), `DistroID` (Go), or `DistroId` (C#). Each SDK validates
it as a nonempty string of at most 256 characters and sends the exact top-level
JSON field `distro_id`. Both server endpoints return `400` when it is missing or
invalid; older SDKs must be upgraded or updated to send this field. Version
0.3.1 corrects the wire spelling used by 0.3.0; camel-case `distroId` is not accepted.

Existing configuration remains supported for immediate sends: supplying the optional `project` /
`Project` option explicitly selects the legacy
`/v1/projects/{URL-encoded-project}/telemetry` endpoint. Use this option with older
servers that do not support `/v1/telemetry`. The Python constructor also preserves
its original positional arguments; use the documented keyword arguments for
secret-only configuration. Only the legacy selector rejects dot-only names
(`.` and `..`) because URL clients normalize those path segments.

Keep ingestion secrets in your application's secret manager/environment.
Do not embed them in a public browser app. The TypeScript SDK targets Node.js,
not untrusted browser clients. TLS trust can be customized for private CAs using
the language's verified transport; never disable certificate/hostname checks.
Custom transports must preserve the deadline, redirect policy, and TLS checks.

## Client status checks (unreleased)

Each SDK offers an explicit, read-only check, defaulting to its configured client ID:

| Language | Method | Result |
| --- | --- | --- |
| Python | `client.check_client_status(client_id=None)` | `ClientStatus(client_id, status)` |
| TypeScript | `await client.checkClientStatus(clientId?)` | `{ client_id, status }` |
| Go | `client.CheckClientStatus(ctx, clientID...)` | `(ClientStatus, error)`; zero or one ID |
| C# | `await client.CheckClientStatusAsync(clientId: null, cancellationToken: token)` | `ClientStatus(ClientId, Status)` |

These call `GET /v1/clients/status?client_id=...` using the ingestion bearer
secret, under any base-URL prefix, regardless of the legacy project selector.
IDs are trimmed and validated against the same 1-256-character limit as emits.
An explicit lookup ID does not change the default and does not require enabling
per-event ID overrides.

Valid HTTP **200**, **403**, and **404** replies return `allowed`, `banned`, and
`not_found` respectively. Go exposes `ClientAllowed`, `ClientBanned`, and
`ClientNotFound`; C# exposes `ClientState.Allowed`, `.Banned`, and `.NotFound`.
The result includes the normalized client ID. `not_found` means no retained
telemetry in the authenticated project; a first-time client may still emit.
Bans are global. Checks are snapshots; ingestion always enforces the current ban.

Checks are never automatic. They do not retry, flush, change pending events,
or register clients. Other HTTP failures use the existing API error
type. Malformed or mismatched replies use the SDK's transport/protocol error
(`ErrClientStatus` in Go), including an ordinary 404 from an older server or
an HTTPS-required 403 without the client-status body. Response bodies are
never included in errors. HTTPS, no redirects, deadlines, and the 64 KiB
response limit still apply. Use a server supporting the new endpoint
([revision e793ed4](https://github.com/ycansener/appmagnifique/commit/e793ed43c490b7ad5c01695f1b3b3a06daeb54ff) or newer).

## Build and CI

The four workflows under `.github/workflows` run independently on changes to
their language or shared integration tests. They test and build packages, then
upload artifacts; they do not publish registries or require production secrets.

Each pipeline also tests real HTTPS batch ingestion and client status against AppMagnifique
revision `e793ed43c490b7ad5c01695f1b3b3a06daeb54ff`. The fixture creates a temporary
database, certificate, and two projects, sends an event without a project selector,
configures accepted event types, checks allowed/banned/unknown clients,
verifies that its secret selected the correct project and rejects a wrong credential, and
cleans up its server and temporary data. See each folder for build commands.

To run the shared integration check locally after building/installing an SDK:

```sh
python tests/integration.py --language python --app-source /path/to/appmagnifique
# Other choices: typescript, go, csharp
```

Requires OpenSSL and the selected language toolchain. Python's SDK must be
installed in the interpreter running the test; TypeScript must be built first.
No AppMagnifique application files or production deployment are modified.
