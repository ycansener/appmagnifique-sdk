# Changelog

## Unreleased

- Add explicit, typed client-status checks to Python, TypeScript, Go, and C#.
  Valid HTTP 200/403/404 replies return allowed/banned/not-found results rather
  than exceptions. Checks accept the configured ID or an explicit ID.
- Reuse authenticated, verified HTTPS transport without flushing or changing
  queued events. Validate status/HTTP-code agreement and the returned client ID;
  unrelated error pages and older servers are not mistaken for client status.
- Test all three states against the real server's client-status endpoint.

## 0.4.0 — 2026-12-30

### Breaking changes

- Python, TypeScript/Node.js, Go, and C# emit calls buffer events by default and
  send them to `/v1/telemetry/batch`. A queued acknowledgement is not a server
  ingestion receipt. Upgrade AppMagnifique to 0.4.0 before upgrading the SDKs.
- Set the per-call immediate-send flag (`sendImmediately` or the language's
  equivalent) to bypass buffering and obtain an individual ingestion receipt.
  Optional legacy project selectors apply only to immediate sends.

### Added

- Flush by interval, event count, and request-size limit, with explicit flush
  and graceful shutdown methods.
- Stable client event IDs and safe retry deduplication. Retryable failures keep
  queued events; permanent per-event rejections are surfaced and removed.
- Bounded memory buffers by default, and optional disk-backed outboxes for
  restart recovery. Disk records contain events, not ingestion credentials.
- Observable delivery failures, capped exponential background retry backoff,
  and validation of complete batch receipts before acknowledging local events.

### Operational notes

- Memory buffers are lost when the client crashes. Gracefully flush before
  normal shutdown; disk mode needs a dedicated writable directory and persistent
  volume to survive container replacement.
- One SDK client/process owns an outbox directory. Do not share it between
  concurrent clients or different projects.
- Server project event allowlists still apply. Invalid or disallowed events
  are not retried indefinitely.

## 0.3.1

- Correct the required request field spelling to `distro_id` in all SDKs.

## 0.3.0

- Add required distribution ID configuration and request metadata.

## 0.2.0

- Identify projects using the ingestion secret without requiring a selector.

## 0.1.0

- Initial Python, TypeScript, Go, and C# SDKs with verified HTTPS ingestion.
