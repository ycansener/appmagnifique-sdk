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
import { Client, APIError, TransportError } from "@appmagnifique/sdk";

const client = new Client({
  baseUrl: process.env.APPMAGNIFIQUE_BASE_URL!,
  secret: process.env.APPMAGNIFIQUE_SECRET!,
  clientId: "my-service",
  clientPublicKey: process.env.APPMAGNIFIQUE_CLIENT_PUBLIC_KEY!,
  distroId: process.env.APPMAGNIFIQUE_DISTRO_ID!,
});
try {
  const receipt = await client.emit("request.completed", { duration_ms: 42, status: 200 });
  console.log(receipt.id, receipt.received_at);
} catch (error) {
  if (error instanceof APIError) console.error("Ingestion rejected:", error.status);
  else if (error instanceof TransportError) console.error("Outcome unknown; do not blindly retry.");
  else throw error;
}
```

The optional third `emit` argument is a `Date`. `timeoutMs` defaults to 10000.
For private CAs configure Node's `NODE_EXTRA_CA_CERTS` before starting the process.
An optional `fetch` implementation supports testing/verified custom transports.
Never set `NODE_TLS_REJECT_UNAUTHORIZED=0`. No redirects or automatic retries.

No project ID or name is needed: the secret selects the project. The optional
`project` option retains the legacy project-specific endpoint.
`distroId` is required, is trimmed, and must contain 1-256 characters.

This is a server-side SDK: never ship project secrets to browsers. The npm package
is not yet published. See the repository README for shared limits and integration tests.
