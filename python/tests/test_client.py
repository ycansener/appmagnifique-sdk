import json
import shutil
import ssl
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

from appmagnifique_sdk import (
    APIError,
    BatchRejectedError,
    Client,
    ClientStatus,
    QueueError,
    TransportError,
)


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

    def test_client_status_states_encoding_and_no_admin_or_legacy_route(self):
        for code, state in ((200, "allowed"), (403, "banned"), (404, "not_found")):
            with self.subTest(code=code):
                client = self.client()
                selected = "test-client" if code == 200 else "user /?&%+#café"
                raw = json.dumps(
                    {"client_id": selected, "status": state, "error": "test-project-secret-only"}
                ).encode()
                client._opener = Mock()
                if code == 200:
                    response = self.response(raw)
                    response.status = code
                    client._opener.open.return_value = response
                    result = client.check_client_status()
                else:
                    client._opener.open.side_effect = HTTPError(
                        client._status_endpoint, code, "failure", {}, BytesIO(raw)
                    )
                    result = client.check_client_status(" " + selected + " ")
                self.assertEqual(result, ClientStatus(selected, state))
                request = client._opener.open.call_args.args[0]
                url = urlsplit(request.full_url)
                self.assertEqual(url.path, "/prefix/v1/clients/status")
                self.assertEqual(parse_qs(url.query), {"client_id": [selected]})
                self.assertEqual(request.get_method(), "GET")
                self.assertIsNone(request.data)
                self.assertEqual(
                    request.get_header("Authorization"), "Bearer test-project-secret-only"
                )
                self.assertEqual(client.pending_count, 0)
                client.close()

    def test_client_status_rejects_malformed_mismatched_and_error_responses(self):
        for code, raw in (
            (200, b"bad"),
            (200, b"[]"),
            (200, b"null"),
            (200, b"x" * 65537),
            (200, b'{"client_id":"wrong","status":"allowed"}'),
            (403, b'{"client_id":"test-client","status":"allowed"}'),
            (404, b'{"error":"Not found."}'),
        ):
            with self.subTest(code=code, length=len(raw)):
                client = self.client()
                client._opener = Mock()
                response = self.response(raw)
                response.status = code
                client._opener.open.return_value = response
                with self.assertRaises(TransportError):
                    client.check_client_status()
                client.close()
        for code in (301, 307, 400, 401, 429, 500):
            client = self.client()
            client._opener = Mock()
            client._opener.open.side_effect = HTTPError(
                client._status_endpoint, code, "test-project-secret-only", {}, BytesIO(b"secret")
            )
            with self.assertRaises(APIError) as caught:
                client.check_client_status()
            self.assertEqual(caught.exception.status, code)
            self.assertNotIn("secret", str(caught.exception))
            self.assertEqual(client._opener.open.call_count, 1)
            client.close()

    def test_client_status_validation_queue_and_closed_client(self):
        client = self.client(flush_interval=3600)
        client._opener = Mock()
        client.emit("event", {})
        for invalid in ("", " ", "x" * 257, 42):
            with self.assertRaises(ValueError):
                client.check_client_status(invalid)
        client._opener.open.assert_not_called()
        response = self.response(b'{"client_id":"test-client","status":"allowed"}')
        response.status = 200
        client._opener.open.return_value = response
        self.assertEqual(client.check_client_status().status, "allowed")
        self.assertEqual(client.pending_count, 1)
        event = client._pending[0]
        batch = self.response(
            json.dumps(
                {
                    "results": [
                        {
                            "event_id": event["event_id"],
                            "status": 201,
                            "id": 1,
                            "received_at": "now",
                        }
                    ]
                }
            ).encode()
        )
        batch.status = 200
        client._opener.open.return_value = batch
        client.close()
        with self.assertRaises(QueueError):
            client.check_client_status()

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
        self.assertEqual(client.emit("event", {}, send_immediately=True).id, 42)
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
            send_immediately=True,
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
                client.emit("event", {}, send_immediately=True)
            self.assertEqual(caught.exception.status, status)
            self.assertNotIn(client._secret, str(caught.exception))
            client._opener.open.assert_called_once()

    def test_transport_and_receipt_errors(self):
        client = self.client()
        client._opener = Mock()
        client._opener.open.side_effect = URLError(client._secret)
        with self.assertRaises(TransportError) as caught:
            client.emit("event", {}, send_immediately=True)
        self.assertNotIn(client._secret, str(caught.exception))
        client._opener.open.side_effect = None
        for body in [b"bad", b"{}", b'{"id":true,"received_at":"now"}', b"x" * 65537]:
            client._opener.open.return_value = self.response(body)
            with self.assertRaises(TransportError):
                client.emit("event", {}, send_immediately=True)

    def queued_client(self, **overrides):
        client = self.client(flush_interval=3600, **overrides)
        client._start_worker = Mock()
        client._opener = Mock()
        client._opener.open.side_effect = self.batch_response
        self.addCleanup(self.safe_close, client)
        return client

    @staticmethod
    def safe_close(client):
        try:
            client.close()
        except Exception:
            pass

    def batch_response(self, request, **kwargs):
        events = json.loads(request.data)["events"]
        response = self.response(
            json.dumps(
                {
                    "results": [
                        {
                            "event_id": event["event_id"],
                            "status": 201,
                            "id": index + 1,
                            "received_at": "now",
                        }
                        for index, event in enumerate(events)
                    ]
                }
            ).encode()
        )
        response.status = 200
        return response

    def outbox(self):
        directory = Path.cwd() / f".test-outbox-{uuid.uuid4()}"
        directory.mkdir()
        self.addCleanup(shutil.rmtree, directory)
        return directory

    def test_default_queue_freezes_payload_and_flush_ignores_project(self):
        client = self.queued_client()
        payload = {"nested": [1]}
        ack = client.emit("event", payload)
        self.assertTrue(ack.queued)
        self.assertEqual(str(uuid.UUID(ack.event_id)), ack.event_id)
        payload["nested"].append(2)
        client._opener.open.assert_not_called()
        receipt = client.flush()[0]
        request = client._opener.open.call_args.args[0]
        self.assertEqual(request.full_url, "https://telemetry.example/prefix/v1/telemetry/batch")
        self.assertEqual(receipt.event_id, ack.event_id)
        event = json.loads(request.data)["events"][0]
        self.assertEqual(event["payload"], {"nested": [1]})
        self.assertEqual(event["event_id"], ack.event_id)
        self.assertEqual(client.pending_count, 0)

    def test_batch_count_and_complete_utf8_size(self):
        client = self.queued_client()
        for _ in range(205):
            client.emit("event", {})
        client.flush()
        self.assertEqual(
            [
                len(json.loads(call.args[0].data)["events"])
                for call in client._opener.open.call_args_list
            ],
            [100, 100, 5],
        )
        large = self.queued_client()
        large.emit("event", {"text": "é" * 70000})
        large.emit("event", {"text": "é" * 70000})
        self.assertEqual(large._opener.open.call_count, 1)  # Flush before adding the next event.
        large.flush()
        for call in large._opener.open.call_args_list:
            self.assertLessEqual(len(call.args[0].data), 256 * 1024)
        with self.assertRaises(ValueError):
            large.emit("event", {"text": "é" * 131072})

    def test_retries_preserve_ids_and_surface_failure(self):
        errors = []
        client = self.queued_client(on_error=errors.append)
        ack = client.emit("event", {})
        client._opener.open.side_effect = URLError("secret information")
        with self.assertRaises(TransportError):
            client.flush()
        first = client._opener.open.call_args.args[0].data
        self.assertEqual(client.pending_count, 1)
        self.assertIs(client.last_error, errors[0])
        client._opener.open.side_effect = self.batch_response
        self.assertEqual(client.flush()[0].event_id, ack.event_id)
        self.assertEqual(first, client._opener.open.call_args.args[0].data)

    def test_permanent_rejections_are_removed_and_sanitized(self):
        errors = []
        directory = self.outbox()
        client = self.queued_client(on_error=errors.append, outbox_directory=directory)
        acknowledgements = [client.emit("event", {}) for _ in range(4)]
        response = self.response(
            json.dumps(
                {
                    "results": [
                        {
                            "event_id": ack.event_id,
                            "status": status,
                            **(
                                {"id": 1, "received_at": "now"}
                                if status == 201
                                else {"error": client._secret}
                            ),
                        }
                        for ack, status in zip(acknowledgements, [201, 400, 403, 409], strict=True)
                    ]
                }
            ).encode()
        )
        response.status = 200
        client._opener.open.side_effect = None
        client._opener.open.return_value = response
        with self.assertRaises(BatchRejectedError) as caught:
            client.flush()
        self.assertEqual([item.status for item in caught.exception.rejections], [400, 403, 409])
        self.assertNotIn(client._secret, str(caught.exception.rejections))
        self.assertEqual(client.pending_count, 0)
        self.assertEqual(list(directory.iterdir()), [])
        self.assertIs(errors[0], caught.exception)

    def test_rejected_batch_does_not_prevent_later_valid_batch(self):
        client = self.queued_client(batch_size=1)
        client.emit("reject", {})
        client.emit("valid", {})

        def respond(request, **kwargs):
            event = json.loads(request.data)["events"][0]
            if event["type"] == "valid":
                return self.batch_response(request, **kwargs)
            response = self.response(
                json.dumps(
                    {
                        "results": [
                            {"event_id": event["event_id"], "status": 409, "error": "conflict"}
                        ]
                    }
                ).encode()
            )
            response.status = 200
            return response

        client._opener.open.side_effect = respond
        with self.assertRaises(BatchRejectedError):
            client.flush()
        self.assertEqual(client._opener.open.call_count, 2)
        self.assertEqual(client.pending_count, 0)

    def test_rejections_remain_observable_if_later_batch_fails(self):
        client = self.queued_client(batch_size=1)
        ack = client.emit("reject", {})
        client.emit("valid", {})

        def respond(request, **kwargs):
            event = json.loads(request.data)["events"][0]
            if event["type"] == "valid":
                raise URLError("offline")
            response = self.response(
                json.dumps(
                    {
                        "results": [
                            {"event_id": event["event_id"], "status": 403, "error": "forbidden"}
                        ]
                    }
                ).encode()
            )
            response.status = 200
            return response

        client._opener.open.side_effect = respond
        with self.assertRaises(TransportError):
            client.flush()
        self.assertEqual(client.pending_count, 1)
        self.assertEqual(client.last_rejections[0].event_id, ack.event_id)
        self.assertEqual(client.last_rejections[0].status, 403)

    def test_transient_http_failures_retain_batch_and_ids(self):
        for status in [429, 503]:
            client = self.queued_client()
            ack = client.emit("event", {})
            client._opener.open.side_effect = HTTPError(
                client.batch_endpoint, status, client._secret, {}, BytesIO(b"bad")
            )
            with self.assertRaises(APIError):
                client.flush()
            first = client._opener.open.call_args.args[0].data
            self.assertEqual(client.pending_count, 1)
            client._opener.open.side_effect = self.batch_response
            self.assertEqual(client.flush()[0].event_id, ack.event_id)
            self.assertEqual(first, client._opener.open.call_args.args[0].data)

    def test_malformed_receipt_is_validated_before_any_removal(self):
        directory = self.outbox()
        client = self.queued_client(outbox_directory=directory)
        acknowledgements = [client.emit("event", {}) for _ in range(2)]
        for results in [
            [
                {
                    "event_id": acknowledgements[0].event_id,
                    "status": 201,
                    "id": 1,
                    "received_at": "now",
                },
                {"event_id": "wrong", "status": 400, "error": "bad"},
            ],
            [],
            [{"event_id": ack.event_id, "status": 500, "error": "bad"} for ack in acknowledgements],
        ]:
            response = self.response(json.dumps({"results": results}).encode())
            response.status = 200
            client._opener.open.side_effect = None
            client._opener.open.return_value = response
            with self.assertRaises(TransportError):
                client.flush()
            self.assertEqual(client.pending_count, 2)
            self.assertEqual(len(list(directory.glob("*.json"))), 2)

    def test_memory_bound_immediate_bypass_and_shutdown(self):
        client = self.queued_client(max_queue_size=1)
        client.emit("queued", {})
        with self.assertRaises(QueueError):
            client.emit("overflow", {})
        client._opener.open.side_effect = None
        client._opener.open.return_value = self.response()
        self.assertEqual(client.emit("immediate", {}, send_immediately=True).id, 42)
        self.assertEqual(client.pending_count, 1)
        client._opener.open.side_effect = self.batch_response
        self.assertEqual(len(client.shutdown()), 1)
        self.assertEqual(client.close(), [])
        with self.assertRaises(QueueError):
            client.emit("closed", {})
        with self.assertRaises(QueueError):
            client.flush()

    def test_disk_restart_replays_stable_ids_and_keeps_unrelated_files(self):
        directory = self.outbox()
        (directory / "unrelated.json").write_text("keep", encoding="utf-8")
        first = self.queued_client(outbox_directory=directory)
        ack = first.emit("event", {"text": "café"})
        raw = (directory / f"{ack.event_id}.json").read_text(encoding="utf-8")
        self.assertNotIn(first._secret, raw)
        first._opener.open.side_effect = URLError("offline")
        with self.assertRaises(TransportError):
            first.shutdown()
        self.assertEqual(first._opener.open.call_count, 1)
        second = self.queued_client(outbox_directory=directory)
        self.assertEqual(second.pending_count, 1)
        self.assertEqual(second.flush()[0].event_id, ack.event_id)
        self.assertEqual(list(directory.iterdir()), [directory / "unrelated.json"])

    def test_outbox_malformed_and_capacity_recovery_fail_without_deleting(self):
        directory = self.outbox()
        file = directory / f"{uuid.uuid4()}.json"
        file.write_text("bad", encoding="utf-8")
        with self.assertRaises(QueueError):
            self.client(outbox_directory=directory)
        self.assertEqual(file.read_text(), "bad")
        file.unlink()
        first = self.queued_client(outbox_directory=directory)
        first.emit("one", {})
        first.emit("two", {})
        first._opener.open.side_effect = URLError("offline")
        self.safe_close(first)
        with self.assertRaises(QueueError):
            self.client(outbox_directory=directory, max_queue_size=1)
        self.assertEqual(len(list(directory.glob("*.json"))), 2)

    def test_worker_flushes_on_time_count_and_respects_retry_backoff(self):
        for batch_size in [1, 100]:
            with self.subTest(batch_size=batch_size):
                sent = threading.Event()
                client = self.client(batch_size=batch_size, flush_interval=0.02)
                self.addCleanup(self.safe_close, client)
                client._opener = Mock()

                def respond(request, sent=sent, **kwargs):
                    response = self.batch_response(request, **kwargs)
                    sent.set()
                    return response

                client._opener.open.side_effect = respond
                self.assertTrue(client.emit("event", {}).queued)
                self.assertTrue(sent.wait(2))
                self.assertEqual(client.pending_count, 0)
                client.close()
                self.assertFalse(client._worker.is_alive())
        failed = threading.Event()
        client = self.client(
            batch_size=1,
            flush_interval=0.01,
            retry_base=0.15,
            retry_max=0.15,
            on_error=lambda _: failed.set(),
        )
        self.addCleanup(self.safe_close, client)
        client._opener = Mock()
        client._opener.open.side_effect = URLError("offline")
        client.emit("event", {})
        self.assertTrue(failed.wait(2))
        time.sleep(0.05)
        self.assertEqual(client._opener.open.call_count, 1)
        client._opener.open.side_effect = self.batch_response
        self.assertEqual(len(client.flush()), 1)
        client.close()

    def test_flush_and_emit_are_thread_safe(self):
        client = self.queued_client()
        with ThreadPoolExecutor(max_workers=8) as pool:
            acknowledgements = list(pool.map(lambda _: client.emit("event", {}), range(20)))
            list(pool.map(lambda _: client.flush(), range(8)))
        self.assertEqual(len({ack.event_id for ack in acknowledgements}), 20)
        self.assertEqual(client._opener.open.call_count, 1)
        self.assertEqual(client.pending_count, 0)

    def test_invalid_batch_configuration(self):
        for overrides in [
            {"max_queue_size": 0},
            {"max_queue_size": True},
            {"batch_size": 101},
            {"batch_size": 0},
            {"flush_interval": 0},
            {"retry_base": float("nan")},
            {"retry_base": 2, "retry_max": 1},
            {"on_error": "bad"},
        ]:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                self.client(**overrides)

    def test_terminal_http_failure_pauses_worker_until_successful_flush(self):
        failed = threading.Event()
        client = self.client(
            batch_size=1, flush_interval=0.01, retry_base=0.01, on_error=lambda _: failed.set()
        )
        self.addCleanup(self.safe_close, client)
        client._opener = Mock()
        client._opener.open.side_effect = HTTPError(
            client.batch_endpoint, 401, "unauthorized", {}, BytesIO(b"bad")
        )
        client.emit("event", {})
        self.assertTrue(failed.wait(2))
        time.sleep(0.05)
        self.assertEqual(client._opener.open.call_count, 1)
        client._opener.open.side_effect = self.batch_response
        client.flush()
        client.close()


if __name__ == "__main__":
    unittest.main()
