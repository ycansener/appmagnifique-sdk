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

The packaged SDKs are version **0.3.1**. Registry publication is not configured:
build/install from source or download workflow artifacts. Package IDs do not
claim that PyPI, npm, or NuGet listings exist.

## Shared contract

Configure the server's HTTPS base URL, ingestion secret,
client ID, distro ID, and **public** key. Call `emit`/`Emit`/`EmitAsync` with an event type and
a JSON-object payload. A timezone-aware timestamp is generated automatically;
you can supply one explicitly. Each SDK posts exactly one event to:

```text
POST /v1/telemetry
Authorization: Bearer <project-secret>
Content-Type: application/json
```

All six required fields (`type`, `payload`, `distro_id`, `client_id`, `client_public_key`,
`timestamp`) are sent. Success requires HTTP **201** and returns `id` and
`received_at`. Client IDs and public keys are metadata, not verified identity;
the SDK does not sign events. Never supply a private key.

Defaults: verified HTTPS, 10-second deadline, no redirects, **no automatic
retries**, no background collection. HTTP endpoints are rejected before sending
credentials. JSON events must fit the server's **256 KiB** UTF-8 body limit.
Invalid configuration/events fail locally; non-201 responses produce a status
error; connection, timeout, and invalid-receipt failures produce a transport
error. Error messages do not contain secrets, response bodies, or payloads.
An ambiguous transport failure may have occurred *after* ingestion: retrying can
create duplicates because the endpoint has no idempotency key.
The secret identifies the project; no project ID or name is required. The server
keeps its stable internal project ID when secrets are rotated. Configure distinct
secrets for every project.

**Upgrade note:** configure the required distro ID using `distro_id` (Python),
`distroId` (TypeScript), `DistroID` (Go), or `DistroId` (C#). Each SDK validates
it as a nonempty string of at most 256 characters and sends the exact top-level
JSON field `distro_id`. Both server endpoints return `400` when it is missing or
invalid; older SDKs must be upgraded or updated to send this field. Version
0.3.1 corrects the wire spelling used by 0.3.0; camel-case `distroId` is not accepted.

Existing configuration remains supported: supplying the optional `project` /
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

## Build and CI

The four workflows under `.github/workflows` run independently on changes to
their language or shared integration tests. They test and build packages, then
upload artifacts; they do not publish registries or require production secrets.

Each pipeline also tests real HTTPS ingestion against AppMagnifique revision
`f113ad3f33a3f2476bebf5c2b9a604a2c90a9004`. The fixture creates a temporary
database, certificate, and two projects, sends an event without a project selector,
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
