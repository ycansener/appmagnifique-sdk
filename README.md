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

These are initial SDKs, version **0.1.0**. Registry publication is not configured:
build/install from source or download workflow artifacts. Package IDs do not
claim that PyPI, npm, or NuGet listings exist.

## Shared contract

Configure the server's HTTPS base URL, project ID **or name**, ingestion secret,
client ID, and **public** key. Call `emit`/`Emit`/`EmitAsync` with an event type and
a JSON-object payload. A timezone-aware timestamp is generated automatically;
you can supply one explicitly. Each SDK posts exactly one event to:

```text
POST /v1/projects/{URL-encoded-project}/telemetry
Authorization: Bearer <project-secret>
Content-Type: application/json
```

All five required fields (`type`, `payload`, `client_id`, `client_public_key`,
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
Use a project ID for a project named `.` or `..`: URL clients normalize
dot-only path segments, so these SDKs reject those names rather than misroute events.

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
`87a53e2640fe13ceaabf5c0b1141573218f47e8b`. The fixture creates a temporary
database and certificate, sends an event with a Unicode/special-character
project name, verifies the stored event and a rejected wrong credential, and
cleans up its server and temporary data. See each folder for build commands.

To run the shared integration check locally after building/installing an SDK:

```sh
python tests/integration.py --language python --app-source /path/to/appmagnifique
# Other choices: typescript, go, csharp
```

Requires OpenSSL and the selected language toolchain. Python's SDK must be
installed in the interpreter running the test; TypeScript must be built first.
No AppMagnifique application files or production deployment are modified.
