import { randomUUID } from "node:crypto";
import { mkdirSync, readdirSync, readSync, openSync, writeFileSync, fsyncSync,
  closeSync, renameSync, unlinkSync } from "node:fs";
import { join } from "node:path";

export type JsonValue = null | boolean | number | string | JsonValue[] | JsonObject;
export type JsonObject = { [key: string]: JsonValue };
export interface Receipt { id: number; received_at: string; event_id?: string }
export interface QueuedAcknowledgement { event_id: string; queued: true }
export interface EmitOptions { timestamp?: Date; sendImmediately?: boolean; clientId?: string }
export interface Rejection { event_id: string; status: number; error: string }
export interface ClientStatus { client_id: string; status: "allowed" | "banned" | "not_found" }
interface EventRecord {
  event_id: string; type: string; payload: JsonObject; distro_id: string;
  client_id: string; client_public_key: string; timestamp: string;
}
const MAX_BODY = 256 * 1024;
const bytes = (body: string) => new TextEncoder().encode(body).length;
const batchBody = (events: EventRecord[]) => JSON.stringify({ events });
const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export interface ClientOptions {
  baseUrl: string;
  project?: string;
  secret: string;
  clientId: string;
  allowClientIdOverrides?: boolean;
  clientPublicKey: string;
  distroId: string;
  timeoutMs?: number;
  fetch?: typeof globalThis.fetch;
  maxQueueSize?: number;
  batchSize?: number;
  flushIntervalMs?: number;
  retryBaseMs?: number;
  retryMaxMs?: number;
  outboxDirectory?: string;
  onError?: (error: Error) => void | Promise<void>;
}

export class QueueError extends Error {
  constructor(message: string) { super(message); this.name = "QueueError"; }
}

export class BatchRejectedError extends Error {
  readonly rejections: readonly Rejection[];
  constructor(rejections: Rejection[]) {
    super(`Telemetry batch contained ${rejections.length} rejected event(s).`);
    this.name = "BatchRejectedError";
    this.rejections = Object.freeze(rejections.map(item => Object.freeze(item)));
  }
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
  readonly batchEndpoint: string;
  readonly #statusEndpoint: string;
  lastError: Error | undefined;
  lastRejections: readonly Rejection[] = [];
  #secret: string;
  #clientId: string;
  #allowClientIdOverrides: boolean;
  #clientPublicKey: string;
  #distroId: string;
  #timeoutMs: number;
  #fetch: typeof globalThis.fetch;
  #pending: EventRecord[] = [];
  #maxQueueSize: number;
  #batchSize: number;
  #flushIntervalMs: number;
  #retryBaseMs: number;
  #retryMaxMs: number;
  #retryDelay: number;
  #retryAt = 0;
  #outbox: string | undefined;
  #onError: ((error: Error) => void | Promise<void>) | undefined;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #tail: Promise<unknown> = Promise.resolve();
  #closed = false;
  #autoBlocked = false;
  #reporting = false;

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
    const prefix = url.pathname.replace(/\/+$/, "");
    url.pathname = prefix + route;
    this.endpoint = url.href;
    url.pathname = prefix + "/v1/telemetry/batch";
    this.batchEndpoint = url.href;
    url.pathname = prefix + "/v1/clients/status";
    this.#statusEndpoint = url.href;
    this.#secret = options.secret;
    this.#clientId = text(options.clientId, "clientId", 256);
    this.#allowClientIdOverrides = options.allowClientIdOverrides ?? false;
    if (typeof this.#allowClientIdOverrides !== "boolean") {
      throw new TypeError("allowClientIdOverrides must be a boolean.");
    }
    this.#clientPublicKey = text(options.clientPublicKey, "clientPublicKey", 16384);
    this.#distroId = text(options.distroId, "distro_id", 256);
    this.#fetch = options.fetch ?? globalThis.fetch;
    this.#maxQueueSize = options.maxQueueSize ?? 1000;
    this.#batchSize = options.batchSize ?? 100;
    if (!Number.isSafeInteger(this.#maxQueueSize) || this.#maxQueueSize < 1) {
      throw new TypeError("maxQueueSize must be a positive integer.");
    }
    if (!Number.isInteger(this.#batchSize) || this.#batchSize < 1 || this.#batchSize > 100) {
      throw new TypeError("batchSize must be an integer from 1 to 100.");
    }
    this.#flushIntervalMs = options.flushIntervalMs ?? 5000;
    this.#retryBaseMs = options.retryBaseMs ?? 1000;
    this.#retryMaxMs = options.retryMaxMs ?? 60000;
    for (const value of [this.#flushIntervalMs, this.#retryBaseMs, this.#retryMaxMs]) {
      if (!Number.isFinite(value) || value <= 0 || value > 2147483647) {
        throw new TypeError("Flush and retry durations must be positive finite timer durations.");
      }
    }
    if (this.#retryMaxMs < this.#retryBaseMs) {
      throw new TypeError("retryMaxMs must be at least retryBaseMs.");
    }
    this.#retryDelay = this.#retryBaseMs;
    if (options.onError !== undefined && typeof options.onError !== "function") {
      throw new TypeError("onError must be a function.");
    }
    this.#onError = options.onError;
    this.#outbox = options.outboxDirectory;
    if (this.#outbox !== undefined) {
      try {
        mkdirSync(this.#outbox, { recursive: true });
        for (const filename of readdirSync(this.#outbox).sort()) {
          if (!filename.endsWith(".json") || !uuidPattern.test(filename.slice(0, -5))) continue;
          if (this.#pending.length >= this.#maxQueueSize) {
            throw new QueueError("Outbox recovery exceeds maxQueueSize.");
          }
          // Bound reads even for malformed records, instead of reading arbitrary files into memory.
          const fd = openSync(join(this.#outbox, filename), "r");
          let raw: Buffer;
          try {
            raw = Buffer.alloc(MAX_BODY + 1);
            const length = readSync(fd, raw, 0, raw.length, 0);
            raw = raw.subarray(0, length);
          } finally { closeSync(fd); }
          if (raw.length > MAX_BODY) throw new TypeError("Outbox record exceeds the size limit.");
          const event: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(raw));
          this.#validateRecord(event, filename.slice(0, -5));
          this.#pending.push(event);
        }
      } catch (error) {
        if (error instanceof QueueError) throw error;
        throw new QueueError("Unable to recover a valid telemetry outbox.");
      }
    }
    this.#schedule();
  }

  get pendingCount(): number { return this.#pending.length; }

  #exclusive<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.#tail.then(operation);
    this.#tail = result.catch(() => {});
    return result;
  }

  #validateRecord(event: unknown, eventId: string): asserts event is EventRecord {
    if (!event || typeof event !== "object" || Array.isArray(event) ||
        Object.keys(event).sort().join(",") !==
        "client_id,client_public_key,distro_id,event_id,payload,timestamp,type") {
      throw new TypeError("Invalid outbox record.");
    }
    const record = event as EventRecord;
    if (record.event_id !== eventId ||
        text(record.type, "type", 100) !== record.type ||
        text(record.client_id, "client_id", 256) !== record.client_id ||
        text(record.client_public_key, "client_public_key", 16384) !== record.client_public_key ||
        text(record.distro_id, "distro_id", 256) !== record.distro_id ||
        !record.payload || typeof record.payload !== "object" || Array.isArray(record.payload) ||
        !validJson(record.payload) || typeof record.timestamp !== "string" ||
        !/(Z|[+-]\d\d:\d\d)$/.test(record.timestamp) ||
        !Number.isFinite(Date.parse(record.timestamp)) || bytes(batchBody([record])) > MAX_BODY) {
      throw new TypeError("Invalid outbox record.");
    }
  }

  #persist(event: EventRecord): void {
    if (this.#outbox === undefined) return;
    const temporary = join(this.#outbox, `${event.event_id}.${randomUUID()}.writing`);
    try {
      const fd = openSync(temporary, "wx", 0o600);
      try { writeFileSync(fd, JSON.stringify(event), "utf8"); fsyncSync(fd); }
      finally { closeSync(fd); }
      renameSync(temporary, join(this.#outbox, `${event.event_id}.json`));
    } catch {
      try { unlinkSync(temporary); } catch { /* The atomic write may not have created a file. */ }
      throw new QueueError("Unable to persist the telemetry event.");
    }
  }

  #report(error: Error): void {
    this.lastError = error;
    if (this.#reporting) return;
    this.#reporting = true;
    try {
      void Promise.resolve(this.#onError?.(error)).catch(() => {
        this.lastError = new QueueError("The telemetry error callback failed.");
      });
    }
    catch { this.lastError = new QueueError("The telemetry error callback failed."); }
    finally { this.#reporting = false; }
  }

  #schedule(): void {
    if (this.#closed || this.#autoBlocked || !this.#pending.length) return;
    if (this.#timer !== undefined && !this.#retryAt && this.#pending.length < this.#batchSize) return;
    if (this.#timer !== undefined) clearTimeout(this.#timer);
    const delay = this.#retryAt ? Math.max(0, this.#retryAt - Date.now()) :
      this.#pending.length >= this.#batchSize ? 0 : this.#flushIntervalMs;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      void this.#exclusive(async () => {
        if (this.#closed || this.#autoBlocked) return;
        try { await this.#flushUnlocked(); } catch { /* Reported by #flushUnlocked. */ }
        this.#schedule();
      });
    }, delay);
    this.#timer.unref();
  }

  emit(eventType: string, payload: JsonObject,
    options: EmitOptions & { sendImmediately: true }): Promise<Receipt>;
  emit(eventType: string, payload: JsonObject, timestamp: Date,
    options: EmitOptions & { sendImmediately: true }): Promise<Receipt>;
  emit(eventType: string, payload: JsonObject,
    timestampOrOptions?: Date | (EmitOptions & { sendImmediately?: false }),
    options?: EmitOptions & { sendImmediately?: false }): Promise<QueuedAcknowledgement>;
  emit(eventType: string, payload: JsonObject, timestampOrOptions?: Date | EmitOptions,
    options?: EmitOptions): Promise<Receipt | QueuedAcknowledgement>;
  async emit(eventType: string, payload: JsonObject,
    timestampOrOptions: Date | EmitOptions = new Date(), options: EmitOptions = {}
  ): Promise<Receipt | QueuedAcknowledgement> {
    const emitOptions = timestampOrOptions instanceof Date ? options : timestampOrOptions;
    const timestamp = timestampOrOptions instanceof Date ? timestampOrOptions :
      emitOptions.timestamp ?? new Date();
    eventType = text(eventType, "eventType", 100);
    if (!payload || Array.isArray(payload) || typeof payload !== "object" || !validJson(payload)) {
      throw new TypeError("payload must be an object containing valid finite JSON values.");
    }
    if (!(timestamp instanceof Date) || !Number.isFinite(timestamp.getTime())) {
      throw new TypeError("timestamp must be a valid Date.");
    }
    if (emitOptions.sendImmediately !== undefined && typeof emitOptions.sendImmediately !== "boolean") {
      throw new TypeError("sendImmediately must be a boolean.");
    }
    if (emitOptions.clientId !== undefined && !this.#allowClientIdOverrides) {
      throw new TypeError("Enable allowClientIdOverrides to supply a per-event client ID.");
    }
    const eventClientId = emitOptions.clientId === undefined ? this.#clientId :
      text(emitOptions.clientId, "clientId", 256);
    const body = JSON.stringify({
      event_id: randomUUID(), type: eventType, payload, client_id: eventClientId,
      client_public_key: this.#clientPublicKey, distro_id: this.#distroId, timestamp: timestamp.toISOString()
    });
    const event: EventRecord = JSON.parse(body);
    if (bytes(emitOptions.sendImmediately ? body : batchBody([event])) > MAX_BODY) {
      throw new TypeError("The event exceeds the 256 KiB request limit.");
    }
    return this.#exclusive(async () => {
      if (this.#closed) throw new QueueError("The telemetry client is closed.");
      if (emitOptions.sendImmediately) {
        const { value } = await this.#request(this.endpoint, body, 201);
        this.#validateReceipt(value);
        return { id: value.id, received_at: value.received_at };
      }
      if (this.#pending.length >= this.#maxQueueSize) {
        throw new QueueError("The telemetry queue is full.");
      }
      if (this.#pending.length &&
          bytes(batchBody([...this.#pending.slice(0, this.#batchSize), event])) > MAX_BODY) {
        await this.#flushUnlocked();
      }
      this.#persist(event);
      this.#pending.push(event);
      this.#schedule();
      return { event_id: event.event_id, queued: true };
    });
  }

  flush(): Promise<Receipt[]> {
    return this.#exclusive(async () => {
      if (this.#closed) throw new QueueError("The telemetry client is closed.");
      try { return await this.#flushUnlocked(); }
      finally { this.#schedule(); }
    });
  }

  close(): Promise<Receipt[]> {
    return this.#exclusive(async () => {
      if (this.#closed) return [];
      this.#closed = true;
      if (this.#timer !== undefined) clearTimeout(this.#timer);
      return this.#flushUnlocked();
    });
  }

  shutdown(): Promise<Receipt[]> { return this.close(); }

  async #flushUnlocked(): Promise<Receipt[]> {
    const receipts: Receipt[] = [];
    const rejected: Rejection[] = [];
    try {
      while (this.#pending.length) {
        const events: EventRecord[] = [];
        for (const event of this.#pending.slice(0, this.#batchSize)) {
          if (bytes(batchBody([...events, event])) > MAX_BODY) break;
          events.push(event);
        }
        const { value } = await this.#request(this.batchEndpoint, batchBody(events), 200);
        if (!value || typeof value !== "object" || !("results" in value) ||
            !Array.isArray(value.results) || value.results.length !== events.length) {
          throw new TransportError("The server returned an invalid batch receipt.");
        }
        const results: Record<string, unknown>[] = value.results;
        for (let index = 0; index < events.length; index++) {
          const result = results[index];
          if (!result || typeof result !== "object" || result.event_id !== events[index]!.event_id) {
            throw new TransportError("The server returned an invalid batch receipt.");
          }
          if (result.status === 201) this.#validateReceipt(result);
          else if (![400, 403, 409].includes(Number(result.status)) ||
              typeof result.status !== "number" || typeof result.error !== "string" || !result.error) {
            throw new TransportError("The server returned an invalid batch receipt.");
          }
        }
        for (let index = 0; index < events.length; index++) {
          const event = events[index]!;
          const result = results[index]!;
          if (this.#outbox !== undefined) {
            try { unlinkSync(join(this.#outbox, `${event.event_id}.json`)); }
            catch { throw new QueueError("Unable to remove an acknowledged outbox event."); }
          }
          this.#pending.shift();
          if (result.status === 201) {
            receipts.push({ event_id: event.event_id, id: Number(result.id),
              received_at: String(result.received_at) });
          } else {
            rejected.push({ event_id: event.event_id, status: Number(result.status),
              error: `Telemetry event rejected (HTTP ${result.status}).` });
            this.lastRejections = Object.freeze(rejected.map(item => Object.freeze({ ...item })));
          }
        }
        this.#retryDelay = this.#retryBaseMs;
        this.#retryAt = 0;
        this.#autoBlocked = false;
      }
      if (rejected.length) throw new BatchRejectedError(rejected);
    } catch (error) {
      this.#autoBlocked = error instanceof APIError && error.status !== 429 && error.status < 500;
      this.#retryAt = Date.now() + this.#retryDelay;
      this.#retryDelay = Math.min(this.#retryMaxMs, this.#retryDelay * 2);
      this.#report(error as Error);
      throw error;
    }
    return receipts;
  }

  #validateReceipt(value: unknown): asserts value is Receipt {
    if (!value || typeof value !== "object" ||
        !("id" in value) || !Number.isSafeInteger(value.id) || Number(value.id) <= 0 ||
        !("received_at" in value) || typeof value.received_at !== "string" || !value.received_at) {
      throw new TransportError("The server returned an invalid ingestion receipt.");
    }
  }

  async checkClientStatus(clientId?: string): Promise<ClientStatus> {
    if (this.#closed) throw new QueueError("The telemetry client is closed.");
    const selected = clientId === undefined ? this.#clientId : text(clientId, "clientId", 256);
    const url = new URL(this.#statusEndpoint);
    url.searchParams.set("client_id", selected);
    const { status, value } = await this.#request(url.href, undefined, [200, 403, 404], "GET");
    const state = ({ 200: "allowed", 403: "banned", 404: "not_found" } as const)[status as 200 | 403 | 404];
    if (!value || typeof value !== "object" || !("client_id" in value) ||
        value.client_id !== selected || !("status" in value) || value.status !== state) {
      throw new TransportError("The server returned an invalid client status.");
    }
    return { client_id: selected, status: state };
  }

  async #request(endpoint: string, body: string | undefined, expectedStatus: number | readonly number[],
    method = "POST"): Promise<{ status: number; value: unknown }> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.#timeoutMs);
    try {
      const response = await this.#fetch(endpoint, {
        method,
        headers: {
          Authorization: `Bearer ${this.#secret}`, "Content-Type": "application/json",
          Accept: "application/json", "User-Agent": "appmagnifique-typescript/0.4.0"
        },
        ...(body === undefined ? {} : { body }), redirect: "manual", signal: controller.signal
      });
      if (!(typeof expectedStatus === "number" ? [expectedStatus] : expectedStatus).includes(response.status)) {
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
      return { status: response.status, value: receipt };
    } catch (error) {
      if (error instanceof APIError || error instanceof TransportError) throw error;
      throw new TransportError("Unable to send telemetry; the outcome may be unknown.");
    } finally { clearTimeout(timer); }
  }
}
