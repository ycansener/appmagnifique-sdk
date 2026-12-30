"""Exercise each SDK against a pinned AppMagnifique checkout over real TLS."""

import argparse
import logging
import os
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--language",
        choices=["python", "typescript", "go", "csharp"],
        nargs="+",
        required=True,
    )
    parser.add_argument("--app-source", type=Path, required=True)
    args = parser.parse_args()
    sys.path.insert(0, str(args.app_source.resolve()))
    from appmagnifique.server import Server, Store

    openssl = shutil.which("openssl")
    if openssl is None and os.name == "nt":
        candidate = (
            Path(os.environ.get("ProgramFiles", r"C:\Program Files"))
            / "Git/usr/bin/openssl.exe"
        )
        if candidate.is_file():
            openssl = str(candidate)
    if openssl is None:
        raise RuntimeError(
            "OpenSSL is required to create the temporary test certificate."
        )
    root = Path(__file__).resolve().parent.parent
    commands = {
        "python": [
            sys.executable,
            "-c",
            (
                "import sys,runpy; sys.path.insert(0, 'src'); "
                "runpy.run_path('tests/integration.py', run_name='__main__')"
            ),
        ],
        "typescript": ["node", "tests/integration.mjs"],
        "go": ["go", "test", "-run", "^TestIntegration$", "-count=1", "-v", "./..."],
        "csharp": [
            "dotnet",
            "run",
            "--project",
            "tests",
            "--configuration",
            "Release",
            "--",
            "--integration",
        ],
    }
    logging.basicConfig(level=logging.ERROR)
    with tempfile.TemporaryDirectory(prefix="appmagnifique-sdk-") as temporary:
        folder = Path(temporary)
        cert, key = folder / "ca.pem", folder / "key.pem"
        subprocess.run(
            [
                openssl,
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-keyout",
                str(key),
                "-out",
                str(cert),
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=DNS:localhost,IP:127.0.0.1",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=30,
        )
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        store = Store(folder / "telemetry.sqlite3")
        server = Server(
            ("127.0.0.1", 0),
            store,
            "test-admin-password-only",
            tls_context=tls,
            projects={
                "SDK / café?#": "test-project-secret-only",
                "Other SDK app": "test-other-project-secret",
            },
        )
        with store.connect() as db:
            db.execute(
                "UPDATE projects SET allowed_event_types = ?", ('["sdk.integration"]',)
            )
            db.execute(
                "INSERT INTO client_bans(client_id, banned_at) VALUES (?, ?)",
                ("sdk-banned-client", "2026-12-30T00:00:00+00:00"),
            )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        env = {
            **os.environ,
            "APPMAGNIFIQUE_BASE_URL": f"https://127.0.0.1:{server.server_port}",
            "APPMAGNIFIQUE_CA_FILE": str(cert),
            "NODE_EXTRA_CA_CERTS": str(cert),
        }
        try:
            for language in args.language:
                subprocess.run(
                    commands[language],
                    cwd=root / language,
                    env=env,
                    check=True,
                    timeout=120,
                )
            with store.connect() as db:
                events = db.execute("SELECT * FROM telemetry ORDER BY id").fetchall()
                project_id = db.execute(
                    "SELECT id FROM projects WHERE name = ?", ("SDK / café?#",)
                ).fetchone()["id"]
            if len(events) != len(args.language):
                raise AssertionError(
                    "Expected exactly one event per SDK; rejected calls must not ingest."
                )
            import json

            for event, language in zip(events, args.language, strict=True):
                assert event["type"] == "sdk.integration"
                assert event["project_id"] == project_id
                assert json.loads(event["payload"]) == {"language": language}
                assert event["client_id"] == "test-client"
                assert event["client_public_key"] == "PUBLIC\nKEY"
                assert event["distro_id"] == "test-distro"
                assert event["event_id"]
                assert event["occurred_at"].endswith("+00:00")
            print(
                "PASS actual AppMagnifique storage, client status, project selection, TLS, and auth:",
                ", ".join(args.language),
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == "__main__":
    main()
