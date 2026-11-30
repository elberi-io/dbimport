import contextlib
import json
import os
import signal
import socket
import ssl
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from tests.configdb import REPO_ROOT

REST_SERVER = REPO_ROOT / "bin" / "restServer"


@dataclass
class Server:
    process: subprocess.Popen[str]
    url: str
    logdir: Path

    def get(self, path: str) -> tuple[int, str]:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        with urllib.request.urlopen(
            self.url + path, context=context, timeout=5
        ) as response:
            return response.status, response.read().decode()

    def stop(self) -> tuple[int, str]:
        """Sends SIGTERM and returns the exit code and the output."""
        self.process.send_signal(signal.SIGTERM)
        output, _ = self.process.communicate(timeout=60)
        return self.process.returncode, output


def _write_certificate(directory: Path) -> tuple[Path, Path]:
    """Writes a throwaway self-signed key pair for localhost."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    keyfile = directory / "host.key"
    certfile = directory / "host.cert"
    keyfile.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
    )
    certfile.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    return keyfile, certfile


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def _wait_until_answering(server: Server) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if server.process.poll() is not None:
            output, _ = server.process.communicate()
            pytest.fail(f"restServer ended early:\n{output}")
        try:
            server.get("/status")
            return
        except OSError:
            time.sleep(0.5)
    pytest.fail("restServer did not answer within 60 seconds")


@pytest.fixture
def start_server(
    clean_config_db: None, tmp_path: Path
) -> Iterator[Callable[[str], Server]]:
    """Starts bin/restServer with an action, 2 workers, TLS and a free
    port; the server is killed after the test if it still runs."""
    started: list[Server] = []

    def _start(action: str) -> Server:
        keyfile, certfile = _write_certificate(tmp_path)
        port = _free_port()
        settings = {
            "DBIMPORT_SERVER__RESTSERVER_ADDRESS": "127.0.0.1",
            "DBIMPORT_SERVER__RESTSERVER_PORT": str(port),
            "DBIMPORT_SERVER__RESTSERVER_WORKERS": "2",
            "DBIMPORT_SERVER__RESTSERVER_KEYFILE": str(keyfile),
            "DBIMPORT_SERVER__RESTSERVER_CERTFILE": str(certfile),
            "DBIMPORT_SERVER__LOGDIR": str(tmp_path),
        }
        process = subprocess.Popen(
            [sys.executable, str(REST_SERVER), action],
            env={**os.environ, **settings},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        server = Server(process, f"https://127.0.0.1:{port}", tmp_path)
        started.append(server)
        _wait_until_answering(server)
        return server

    yield _start
    # Workers outlive a killed main process and keep the output pipe open,
    # so the whole process group goes.
    for server in started:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(server.process.pid, signal.SIGKILL)
        server.process.communicate()


def test_rest_server_no_daemon_answers_status_over_tls(
    start_server: Callable[[str], Server],
) -> None:
    server = start_server("noDaemon")

    status, body = server.get("/status")

    assert status == 200
    assert json.loads(body)["status"] == "ok"


def test_rest_server_no_daemon_ends_with_0_on_sigterm(
    start_server: Callable[[str], Server],
) -> None:
    server = start_server("noDaemon")

    returncode, _ = server.stop()

    assert returncode == 0
