import json
import ssl
import unittest
from datetime import datetime, timezone
from io import BytesIO
from unittest.mock import Mock
from urllib.error import HTTPError, URLError

from appmagnifique_sdk import APIError, Client, TransportError


class ClientTests(unittest.TestCase):
    def client(self, **overrides):
        options = dict(
            base_url="https://telemetry.example/prefix/",
            project="SDK / café?#",
            secret="test-project-secret-only",
            client_id=" test-client ",
            client_public_key=" PUBLIC\nKEY ",
            distro_id=" test-distro ",
        )
        options.update(overrides)
        return Client(**options)

    def response(self, body=b'{"id":42,"received_at":"2026-12-27T00:00:00Z"}'):
        response = Mock()
        response.status = 201
        response.read.return_value = body
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        return response

    def test_secret_only_request_does_not_require_a_project(self):
        client = Client(
            base_url="https://telemetry.example/prefix/",
            secret="test-project-secret-only",
            client_id="test-client",
            client_public_key="PUBLIC\nKEY",
            distro_id="test-distro",
        )
        client._opener = Mock()
        client._opener.open.return_value = self.response()
        self.assertEqual(client.emit("event", {}).id, 42)
        request = client._opener.open.call_args.args[0]
        self.assertEqual(request.full_url, "https://telemetry.example/prefix/v1/telemetry")
        self.assertEqual(request.get_header("Authorization"), "Bearer test-project-secret-only")
        self.assertNotIn("project", json.loads(request.data))
        legacy = Client(
            "https://telemetry.example",
            "old-project",
            "test-project-secret-only",
            "test-client",
            "PUBLIC\nKEY",
            distro_id="test-distro",
        )
        self.assertEqual(
            legacy.endpoint, "https://telemetry.example/v1/projects/old-project/telemetry"
        )

    def test_request_contract_and_receipt(self):
        client = self.client()
        client._opener = Mock()
        client._opener.open.return_value = self.response()
        receipt = client.emit(
            " request.completed ",
            {"duration_ms": 42, "nested": [True, None, "café"]},
            timestamp=datetime(2026, 12, 27, tzinfo=timezone.utc),
        )
        self.assertEqual(receipt.id, 42)
        request = client._opener.open.call_args.args[0]
        self.assertEqual(
            request.full_url,
            "https://telemetry.example/prefix/v1/projects/SDK%20%2F%20caf%C3%A9%3F%23/telemetry",
        )
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.get_header("Authorization"), "Bearer test-project-secret-only")
        body = json.loads(request.data)
        self.assertEqual(body["type"], "request.completed")
        self.assertEqual(body["client_id"], "test-client")
        self.assertEqual(body["client_public_key"], "PUBLIC\nKEY")
        self.assertEqual(body["distro_id"], "test-distro")
        self.assertNotIn("distroId", body)
        self.assertEqual(body["timestamp"], "2026-12-27T00:00:00+00:00")
        self.assertEqual(body["payload"]["duration_ms"], 42)
        self.assertEqual(client._opener.open.call_args.kwargs["timeout"], 10)

    def test_invalid_configuration(self):
        for overrides in [
            {"base_url": "http://localhost"},
            {"base_url": "https://user:password@example.com"},
            {"base_url": "https://example.com?query=1"},
            {"base_url": "https://example.com#fragment"},
            {"project": ""},
            {"project": ".."},
            {"secret": "bad"},
            {"secret": "secret containing spaces"},
            {"client_id": ""},
            {"client_public_key": ""},
            {"distro_id": None},
            {"distro_id": ""},
            {"distro_id": "   "},
            {"distro_id": 42},
            {"distro_id": "x" * 257},
            {"timeout": 0},
            {"timeout": float("nan")},
        ]:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                self.client(**overrides)
        with self.assertRaises(ValueError):
            self.client(ssl_context=ssl._create_unverified_context())

    def test_invalid_events_never_send(self):
        client = self.client()
        client._opener = Mock()
        for event_type, payload, timestamp in [
            ("", {}, None),
            ("event", [], None),
            ("event", {"value": float("nan")}, None),
            ("event", {"value": object()}, None),
            ("event", {"value": "é" * (256 * 1024)}, None),
            ("event", {}, datetime(2026, 12, 27)),
        ]:
            with self.subTest(payload=str(payload)[:30]), self.assertRaises(ValueError):
                client.emit(event_type, payload, timestamp=timestamp)
        client._opener.open.assert_not_called()

    def test_status_errors_are_redacted_and_never_retried(self):
        for status in [301, 302, 307, 400, 401, 403, 413, 500]:
            client = self.client()
            client._opener = Mock()
            client._opener.open.side_effect = HTTPError(
                client.endpoint, status, client._secret, {}, BytesIO(client._secret.encode())
            )
            with self.assertRaises(APIError) as caught:
                client.emit("event", {})
            self.assertEqual(caught.exception.status, status)
            self.assertNotIn(client._secret, str(caught.exception))
            client._opener.open.assert_called_once()

    def test_transport_and_receipt_errors(self):
        client = self.client()
        client._opener = Mock()
        client._opener.open.side_effect = URLError(client._secret)
        with self.assertRaises(TransportError) as caught:
            client.emit("event", {})
        self.assertNotIn(client._secret, str(caught.exception))
        client._opener.open.side_effect = None
        for body in [b"bad", b"{}", b'{"id":true,"received_at":"now"}', b"x" * 65537]:
            client._opener.open.return_value = self.response(body)
            with self.assertRaises(TransportError):
                client.emit("event", {})


if __name__ == "__main__":
    unittest.main()
