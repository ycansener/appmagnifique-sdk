export type JsonValue = null | boolean | number | string | JsonValue[] | JsonObject;
export type JsonObject = { [key: string]: JsonValue };
export interface Receipt { id: number; received_at: string }
export interface ClientOptions {
  baseUrl: string;
  project?: string;
  secret: string;
  clientId: string;
  clientPublicKey: string;
  distroId: string;
  timeoutMs?: number;
  fetch?: typeof globalThis.fetch;
}

export class APIError extends Error {
  constructor(public readonly status: number) {
    super(`Telemetry request failed (HTTP ${status}).`);
    this.name = "APIError";
  }
}

export class TransportError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TransportError";
  }
}

function text(value: string, name: string, limit: number): string {
  if (typeof value !== "string" || Array.from(value.trim()).length < 1 ||
      Array.from(value.trim()).length > limit) {
    throw new TypeError(`${name} must contain 1-${limit} characters.`);
  }
  return value.trim();
}

function validJson(value: unknown, ancestors = new Set<unknown>()): boolean {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (typeof value !== "object" || ancestors.has(value)) return false;
  if (!Array.isArray(value) && Object.getPrototypeOf(value) !== Object.prototype &&
      Object.getPrototypeOf(value) !== null) return false;
  ancestors.add(value);
  const valid = Object.values(value).every(child => validJson(child, ancestors));
  ancestors.delete(value);
  return valid;
}

export class Client {
  readonly endpoint: string;
  #secret: string;
  #clientId: string;
  #clientPublicKey: string;
  #distroId: string;
  #timeoutMs: number;
  #fetch: typeof globalThis.fetch;

  constructor(options: ClientOptions) {
    let url: URL;
    try { url = new URL(options.baseUrl); }
    catch { throw new TypeError("baseUrl must be an absolute HTTPS URL."); }
    if (url.protocol !== "https:" || url.username || url.password || url.search || url.hash) {
      throw new TypeError("baseUrl must be HTTPS without credentials, query, or fragment.");
    }
    let route = "/v1/telemetry";
    if (options.project !== undefined) {
      const project = text(options.project, "project", 100);
      if (project === "." || project === "..") throw new TypeError("Use the project ID for a dot-only project name.");
      if (/[\u0000-\u001f]/u.test(project)) throw new TypeError("project contains control characters.");
      route = `/v1/projects/${encodeURIComponent(project)}/telemetry`;
    }
    if (typeof options.secret !== "string" || !/^[\x21-\x7e]{16,256}$/.test(options.secret)) {
      throw new TypeError("secret must be 16-256 printable ASCII characters without spaces.");
    }
    this.#timeoutMs = options.timeoutMs ?? 10000;
    if (!Number.isFinite(this.#timeoutMs) || this.#timeoutMs <= 0 || this.#timeoutMs > 2147483647) {
      throw new TypeError("timeoutMs must be a positive finite timer duration.");
    }
    url.pathname = url.pathname.replace(/\/+$/, "") + route;
    this.endpoint = url.href;
    this.#secret = options.secret;
    this.#clientId = text(options.clientId, "clientId", 256);
    this.#clientPublicKey = text(options.clientPublicKey, "clientPublicKey", 16384);
    this.#distroId = text(options.distroId, "distro_id", 256);
    this.#fetch = options.fetch ?? globalThis.fetch;
  }

  async emit(eventType: string, payload: JsonObject, timestamp = new Date()): Promise<Receipt> {
    eventType = text(eventType, "eventType", 100);
    if (!payload || Array.isArray(payload) || typeof payload !== "object" || !validJson(payload)) {
      throw new TypeError("payload must be an object containing valid finite JSON values.");
    }
    if (!(timestamp instanceof Date) || !Number.isFinite(timestamp.getTime())) {
      throw new TypeError("timestamp must be a valid Date.");
    }
    const body = JSON.stringify({
      type: eventType, payload, client_id: this.#clientId,
      client_public_key: this.#clientPublicKey, distro_id: this.#distroId, timestamp: timestamp.toISOString()
    });
    if (new TextEncoder().encode(body).length > 256 * 1024) {
      throw new TypeError("The event exceeds the 256 KiB request limit.");
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.#timeoutMs);
    try {
      const response = await this.#fetch(this.endpoint, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${this.#secret}`, "Content-Type": "application/json",
          Accept: "application/json", "User-Agent": "appmagnifique-typescript/0.3.1"
        },
        body, redirect: "manual", signal: controller.signal
      });
      if (response.status !== 201) {
        await response.body?.cancel();
        throw new APIError(response.status);
      }
      const reader = response.body?.getReader();
      if (!reader) throw new TransportError("The server returned an invalid ingestion receipt.");
      const chunks: Uint8Array[] = [];
      let length = 0;
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        length += value.length;
        if (length > 65536) {
          await reader.cancel();
          throw new TransportError("The server returned an invalid ingestion receipt.");
        }
        chunks.push(value);
      }
      const bytes = new Uint8Array(length);
      let offset = 0;
      for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.length; }
      let receipt: unknown;
      try { receipt = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); }
      catch { throw new TransportError("The server returned an invalid ingestion receipt."); }
      if (!receipt || typeof receipt !== "object" ||
          !("id" in receipt) || !Number.isSafeInteger(receipt.id) || Number(receipt.id) <= 0 ||
          !("received_at" in receipt) || typeof receipt.received_at !== "string" || !receipt.received_at) {
        throw new TransportError("The server returned an invalid ingestion receipt.");
      }
      return { id: Number(receipt.id), received_at: receipt.received_at };
    } catch (error) {
      if (error instanceof APIError || error instanceof TransportError) throw error;
      throw new TransportError("Unable to send telemetry; the outcome may be unknown.");
    } finally { clearTimeout(timer); }
  }
}
