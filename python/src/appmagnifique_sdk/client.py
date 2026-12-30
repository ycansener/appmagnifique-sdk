import json
import math
import os
import ssl
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from http.client import HTTPException
from pathlib import Path
from typing import Callable, Literal
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

MAX_BODY = 256 * 1024


class APIError(Exception):
    def __init__(self, status: int):
        self.status = status
        super().__init__(f"Telemetry request failed (HTTP {status}).")


class TransportError(Exception):
    pass


@dataclass(frozen=True)
class Receipt:
    id: int
    received_at: str
    event_id: str | None = None


@dataclass(frozen=True)
class ClientStatus:
    client_id: str
    status: Literal["allowed", "banned", "not_found"]


@dataclass(frozen=True)
class QueuedAcknowledgement:
    event_id: str
    queued: bool = True


@dataclass(frozen=True)
class Rejection:
    event_id: str
    status: int
    error: str


class BatchRejectedError(Exception):
    def __init__(self, rejections: list[Rejection]):
        self.rejections = tuple(rejections)
        super().__init__(f"Telemetry batch contained {len(rejections)} rejected event(s).")


class QueueError(Exception):
    pass


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _text(value: str, name: str, limit: int) -> str:
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= limit:
        raise ValueError(f"{name} must contain 1-{limit} characters.")
    return value.strip()


class Client:
    def __init__(
        self,
        base_url: str,
        project: str | None = None,
        secret: str = "",
        client_id: str = "",
        client_public_key: str = "",
        *,
        distro_id: str,
        timeout: float = 10,
        ssl_context: ssl.SSLContext | None = None,
        max_queue_size: int = 1000,
        batch_size: int = 100,
        flush_interval: float = 5,
        retry_base: float = 1,
        retry_max: float = 60,
        outbox_directory: str | Path | None = None,
        on_error: Callable[[Exception], None] | None = None,
    ):
        try:
            url = urlsplit(base_url)
            port = url.port
        except (TypeError, ValueError):
            raise ValueError("base_url must be an absolute HTTPS URL.") from None
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
            or port == 0
        ):
            raise ValueError(
                "base_url must be an HTTPS URL without credentials, query, or fragment."
            )
        route = "/v1/telemetry"
        if project is not None:
            project = _text(project, "project", 100)
            if project in {".", ".."}:
                raise ValueError("Use the project ID for a dot-only project name.")
            if any(ord(char) < 32 for char in project):
                raise ValueError("project must not contain control characters.")
            route = f"/v1/projects/{quote(project, safe='')}/telemetry"
        if (
            not isinstance(secret, str)
            or not 16 <= len(secret) <= 256
            or any(not 33 <= ord(char) <= 126 for char in secret)
        ):
            raise ValueError(
                "secret must contain 16-256 printable ASCII characters without spaces."
            )
        if not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be a positive finite number of seconds.")
        context = ssl_context or ssl.create_default_context()
        if not context.check_hostname or context.verify_mode != ssl.CERT_REQUIRED:
            raise ValueError("TLS hostname and certificate verification must remain enabled.")
        path = url.path.rstrip("/") + route
        self.endpoint = urlunsplit((url.scheme, url.netloc, path, "", ""))
        self.batch_endpoint = urlunsplit(
            (url.scheme, url.netloc, url.path.rstrip("/") + "/v1/telemetry/batch", "", "")
        )
        self._status_endpoint = urlunsplit(
            (url.scheme, url.netloc, url.path.rstrip("/") + "/v1/clients/status", "", "")
        )
        self._secret = secret
        self._client_id = _text(client_id, "client_id", 256)
        self._client_public_key = _text(client_public_key, "client_public_key", 16384)
        self._distro_id = _text(distro_id, "distro_id", 256)
        self._timeout = timeout
        self._opener = build_opener(HTTPSHandler(context=context), _NoRedirect())
        if type(max_queue_size) is not int or max_queue_size < 1:
            raise ValueError("max_queue_size must be a positive integer.")
        if type(batch_size) is not int or not 1 <= batch_size <= 100:
            raise ValueError("batch_size must be an integer from 1 to 100.")
        for name, value in [
            ("flush_interval", flush_interval),
            ("retry_base", retry_base),
            ("retry_max", retry_max),
        ]:
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be positive and finite.")
        if retry_max < retry_base:
            raise ValueError("retry_max must be at least retry_base.")
        if on_error is not None and not callable(on_error):
            raise ValueError("on_error must be callable.")
        self._max_queue_size = max_queue_size
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._retry_base = retry_base
        self._retry_max = retry_max
        self._retry_delay = retry_base
        self._retry_at = 0.0
        self._on_error = on_error
        self._callback_state = threading.local()
        self.last_error: Exception | None = None
        self.last_rejections: tuple[Rejection, ...] = ()
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._closed = False
        self._auto_blocked = False
        self._worker: threading.Thread | None = None
        self._pending: list[dict] = []
        self._outbox = Path(outbox_directory) if outbox_directory is not None else None
        if self._outbox is not None:
            try:
                self._outbox.mkdir(parents=True, exist_ok=True)
                for file in sorted(self._outbox.glob("*.json")):
                    try:
                        if str(uuid.UUID(file.stem)) != file.stem:
                            continue
                    except ValueError:
                        continue
                    if len(self._pending) >= max_queue_size:
                        raise QueueError("Outbox recovery exceeds max_queue_size.")
                    with file.open("rb") as stream:
                        raw = stream.read(MAX_BODY + 1)
                    if len(raw) > MAX_BODY:
                        raise ValueError("Outbox record exceeds the size limit.")
                    event = json.loads(raw.decode("utf-8"))
                    self._validate_record(event, file.stem)
                    self._pending.append(event)
            except QueueError:
                raise
            except (OSError, ValueError, TypeError, UnicodeError, OverflowError):
                raise QueueError("Unable to recover a valid telemetry outbox.") from None
        if self._pending:
            self._start_worker()

    @property
    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    @staticmethod
    def _encode(value: object) -> bytes:
        try:
            return json.dumps(
                value, allow_nan=False, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
        except (ValueError, TypeError, OverflowError, UnicodeError):
            raise ValueError("payload must contain valid finite JSON values.") from None

    def _validate_record(self, event: dict, event_id: str) -> None:
        fields = {
            "event_id",
            "type",
            "payload",
            "client_id",
            "client_public_key",
            "distro_id",
            "timestamp",
        }
        if not isinstance(event, dict) or set(event) != fields or event["event_id"] != event_id:
            raise ValueError("Invalid outbox record.")
        for key, limit in [
            ("type", 100),
            ("client_id", 256),
            ("client_public_key", 16384),
            ("distro_id", 256),
        ]:
            if _text(event[key], key, limit) != event[key]:
                raise ValueError("Invalid outbox record.")
        if not isinstance(event["payload"], dict):
            raise ValueError("Invalid outbox record.")
        timestamp = datetime.fromisoformat(event["timestamp"])
        if timestamp.utcoffset() is None:
            raise ValueError("Invalid outbox timestamp.")
        if len(self._encode({"events": [event]})) > MAX_BODY:
            raise ValueError("Outbox event exceeds the request limit.")

    def emit(
        self,
        event_type: str,
        payload: dict,
        *,
        timestamp: datetime | None = None,
        send_immediately: bool = False,
    ) -> Receipt | QueuedAcknowledgement:
        event_type = _text(event_type, "event_type", 100)
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object.")
        timestamp = timestamp if timestamp is not None else datetime.now(timezone.utc)
        if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
            raise ValueError("timestamp must be a timezone-aware datetime.")
        if type(send_immediately) is not bool:
            raise ValueError("send_immediately must be a boolean.")
        event = {
            "event_id": str(uuid.uuid4()),
            "type": event_type,
            "payload": payload,
            "client_id": self._client_id,
            "client_public_key": self._client_public_key,
            "distro_id": self._distro_id,
            "timestamp": timestamp.astimezone(timezone.utc).isoformat(),
        }
        body = self._encode(event)
        event = json.loads(body)  # Freeze nested caller-owned payloads before returning.
        if len(body if send_immediately else self._encode({"events": [event]})) > MAX_BODY:
            raise ValueError("The event exceeds the 256 KiB request limit.")
        with self._lock:
            if self._closed:
                raise QueueError("The telemetry client is closed.")
            if send_immediately:
                _, value = self._request(self.endpoint, body, 201)
                self._validate_receipt(value)
                return Receipt(value["id"], value["received_at"])
            if len(self._pending) >= self._max_queue_size:
                raise QueueError("The telemetry queue is full.")
            if (
                self._pending
                and len(self._encode({"events": self._pending[: self._batch_size] + [event]}))
                > MAX_BODY
            ):
                self._flush_locked()
            self._persist(event)
            self._pending.append(event)
            self._start_worker()
            if len(self._pending) >= self._batch_size:
                self._wake.set()
            return QueuedAcknowledgement(event["event_id"])

    def _persist(self, event: dict) -> None:
        if self._outbox is None:
            return
        target = self._outbox / f"{event['event_id']}.json"
        temporary = self._outbox / f"{event['event_id']}.{uuid.uuid4()}.writing"
        try:
            with temporary.open("xb") as stream:
                stream.write(self._encode(event))
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(target)
        except OSError:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
            raise QueueError("Unable to persist the telemetry event.") from None

    def _report(self, error: Exception) -> None:
        self.last_error = error
        if self._on_error is not None and not getattr(self._callback_state, "active", False):
            self._callback_state.active = True
            try:
                self._on_error(error)
            except Exception:
                self.last_error = QueueError("The telemetry error callback failed.")
            finally:
                self._callback_state.active = False

    def _start_worker(self) -> None:
        if self._worker is None:
            self._worker = threading.Thread(target=self._run, daemon=True)
            self._worker.start()

    def _run(self) -> None:
        deadline = time.monotonic() + self._flush_interval
        while True:
            retry_at = self._retry_at if self._pending and not self._auto_blocked else 0
            self._wake.wait(max(0, (retry_at or deadline) - time.monotonic()))
            self._wake.clear()
            with self._lock:
                if self._closed:
                    return
                now = time.monotonic()
                if (
                    self._pending
                    and not self._auto_blocked
                    and now >= self._retry_at
                    and (
                        self._retry_at or now >= deadline or len(self._pending) >= self._batch_size
                    )
                ):
                    try:
                        self._flush_locked()
                    except Exception:
                        pass  # _flush_locked exposes every failure via last_error/on_error.
                    deadline = time.monotonic() + self._flush_interval
                elif now >= deadline:
                    deadline = now + self._flush_interval

    def flush(self) -> list[Receipt]:
        """Drain pending batches once each; on failure retain unacknowledged events."""
        with self._lock:
            if self._closed:
                raise QueueError("The telemetry client is closed.")
            return self._flush_locked()

    def _flush_locked(self) -> list[Receipt]:
        receipts: list[Receipt] = []
        rejected: list[Rejection] = []
        try:
            while self._pending:
                events: list[dict] = []
                for event in self._pending[: self._batch_size]:
                    if len(self._encode({"events": events + [event]})) > MAX_BODY:
                        break
                    events.append(event)
                _, value = self._request(self.batch_endpoint, self._encode({"events": events}), 200)
                results = value.get("results") if isinstance(value, dict) else None
                if not isinstance(results, list) or len(results) != len(events):
                    raise TransportError("The server returned an invalid batch receipt.")
                for event, result in zip(events, results, strict=True):
                    if (
                        not isinstance(result, dict)
                        or result.get("event_id") != event["event_id"]
                        or type(result.get("status")) is not int
                    ):
                        raise TransportError("The server returned an invalid batch receipt.")
                    if result["status"] == 201:
                        self._validate_receipt(result)
                    elif result["status"] not in {400, 403, 409} or (
                        not isinstance(result.get("error"), str) or not result["error"]
                    ):
                        raise TransportError("The server returned an invalid batch receipt.")
                for event, result in zip(events, results, strict=True):
                    if self._outbox is not None:
                        try:
                            (self._outbox / f"{event['event_id']}.json").unlink()
                        except OSError:
                            raise QueueError(
                                "Unable to remove an acknowledged outbox event."
                            ) from None
                    self._pending.pop(0)
                    if result["status"] == 201:
                        receipts.append(
                            Receipt(result["id"], result["received_at"], event["event_id"])
                        )
                    else:
                        rejected.append(
                            Rejection(
                                event["event_id"],
                                result["status"],
                                f"Telemetry event rejected (HTTP {result['status']}).",
                            )
                        )
                        self.last_rejections = tuple(rejected)
                self._retry_delay = self._retry_base
                self._retry_at = 0
                self._auto_blocked = False
            if rejected:
                raise BatchRejectedError(rejected)
        except Exception as error:
            self._auto_blocked = (
                isinstance(error, APIError) and error.status != 429 and error.status < 500
            )
            self._retry_at = time.monotonic() + self._retry_delay
            self._retry_delay = min(self._retry_max, self._retry_delay * 2)
            self._wake.set()
            self._report(error)
            raise
        return receipts

    def close(self) -> list[Receipt]:
        try:
            with self._lock:
                if self._closed:
                    return []
                self._closed = True
                self._wake.set()
                return self._flush_locked()
        finally:
            if (
                self._worker is not None
                and self._worker is not threading.current_thread()
                and not getattr(self._callback_state, "active", False)
            ):
                self._worker.join()

    shutdown = close

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    @staticmethod
    def _validate_receipt(value: object) -> None:
        if (
            not isinstance(value, dict)
            or type(value.get("id")) is not int
            or value["id"] <= 0
            or not isinstance(value.get("received_at"), str)
            or not value["received_at"]
        ):
            raise TransportError("The server returned an invalid ingestion receipt.")

    def check_client_status(self, client_id: str | None = None) -> ClientStatus:
        with self._lock:
            if self._closed:
                raise QueueError("The telemetry client is closed.")
        selected = self._client_id if client_id is None else _text(client_id, "client_id", 256)
        status, value = self._request(
            self._status_endpoint + "?client_id=" + quote(selected, safe=""),
            None,
            (200, 403, 404),
            method="GET",
        )
        state = {200: "allowed", 403: "banned", 404: "not_found"}[status]
        if value.get("client_id") != selected or value.get("status") != state:
            raise TransportError("The server returned an invalid client status.")
        return ClientStatus(selected, value["status"])

    def _request(
        self,
        endpoint: str,
        body: bytes | None,
        expected_status: int | tuple[int, ...],
        *,
        method: str = "POST",
    ) -> tuple[int, dict]:
        request = Request(
            endpoint,
            data=body,
            method=method,
            headers={
                "Authorization": f"Bearer {self._secret}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "appmagnifique-python/0.4.0",
            },
        )
        expected = (expected_status,) if isinstance(expected_status, int) else expected_status
        try:
            try:
                response = self._opener.open(request, timeout=self._timeout)
            except HTTPError as error:
                if error.code not in expected:
                    error.close()
                    raise APIError(error.code) from None
                response = error
            with response:
                status = response.status
                if status not in expected:
                    raise APIError(status)
                raw = response.read(65537)
        except (URLError, OSError, TimeoutError, HTTPException):
            raise TransportError("Unable to send telemetry; the outcome may be unknown.") from None
        try:
            value = json.loads(raw) if len(raw) <= 65536 else None
            if not isinstance(value, dict):
                raise ValueError()
        except (ValueError, UnicodeError):
            raise TransportError("The server returned an invalid ingestion receipt.") from None
        return status, value
