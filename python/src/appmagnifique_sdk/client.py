import json
import math
import ssl
from dataclasses import dataclass
from datetime import datetime, timezone
from http.client import HTTPException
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
        self._secret = secret
        self._client_id = _text(client_id, "client_id", 256)
        self._client_public_key = _text(client_public_key, "client_public_key", 16384)
        self._distro_id = _text(distro_id, "distro_id", 256)
        self._timeout = timeout
        self._opener = build_opener(HTTPSHandler(context=context), _NoRedirect())

    def emit(self, event_type: str, payload: dict, *, timestamp: datetime | None = None) -> Receipt:
        event_type = _text(event_type, "event_type", 100)
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object.")
        timestamp = timestamp if timestamp is not None else datetime.now(timezone.utc)
        if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
            raise ValueError("timestamp must be a timezone-aware datetime.")
        try:
            body = json.dumps(
                {
                    "type": event_type,
                    "payload": payload,
                    "client_id": self._client_id,
                    "client_public_key": self._client_public_key,
                    "distro_id": self._distro_id,
                    "timestamp": timestamp.astimezone(timezone.utc).isoformat(),
                },
                allow_nan=False,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        except (ValueError, TypeError, OverflowError, UnicodeError):
            raise ValueError("payload must contain valid finite JSON values.") from None
        if len(body) > MAX_BODY:
            raise ValueError("The event exceeds the 256 KiB request limit.")
        request = Request(
            self.endpoint,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {self._secret}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "appmagnifique-python/0.3.1",
            },
        )
        try:
            with self._opener.open(request, timeout=self._timeout) as response:
                if response.status != 201:
                    raise APIError(response.status)
                raw = response.read(65537)
        except HTTPError as error:
            error.close()
            raise APIError(error.code) from None
        except (URLError, OSError, TimeoutError, HTTPException):
            raise TransportError("Unable to send telemetry; the outcome may be unknown.") from None
        try:
            value = json.loads(raw) if len(raw) <= 65536 else None
            if (
                not isinstance(value, dict)
                or type(value.get("id")) is not int
                or value["id"] <= 0
                or not isinstance(value.get("received_at"), str)
                or not value["received_at"]
            ):
                raise ValueError()
        except (ValueError, UnicodeError):
            raise TransportError("The server returned an invalid ingestion receipt.") from None
        return Receipt(value["id"], value["received_at"])
