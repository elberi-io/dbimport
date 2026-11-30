import contextlib
import json
import os
import re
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
# Time, level and logger name of a line in the --debug format.
LOG_LINE = re.compile(
    r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} [A-Z]+ (\S+) ", re.MULTILINE
)


@dataclass
class Server:
    process: subprocess.Popen[bytes]
    url: str
    logdir: Path
    output_file: Path

    def output(self) -> str:
        return self.output_file.read_text()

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
        self.process.wait(timeout=60)
        return self.process.returncode, self.output()

    def end(self) -> str:
        """Kills the process group and returns the output; workers outlive
        a killed main process."""
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait()
        return self.output()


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
            pytest.fail(f"restServer ended early:\n{server.end()}")
        try:
            server.get("/status")
            return
        except OSError:
            time.sleep(0.5)
    pytest.fail("restServer did not answer within 60 seconds")


@pytest.fixture
def launch_server(
    clean_config_db: None, tmp_path: Path
) -> Iterator[Callable[..., Server]]:
    """Starts bin/restServer with the arguments, 2 workers, TLS and a free
    port, without waiting for it; the server is killed after the test if
    it still runs."""
    started: list[Server] = []

    def _launch(
        *arguments: str, keyfile: Path | None = None, certfile: Path | None = None
    ) -> Server:
        if keyfile is None or certfile is None:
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
        # A file, not a pipe: a pipe nobody reads blocks a server that
        # writes much.
        output_file = tmp_path / f"output-{len(started)}.txt"
        with output_file.open("wb") as output:
            process = subprocess.Popen(
                [sys.executable, str(REST_SERVER), *arguments],
                env={**os.environ, **settings},
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        server = Server(process, f"https://127.0.0.1:{port}", tmp_path, output_file)
        started.append(server)
        return server

    yield _launch
    for server in started:
        server.end()


@pytest.fixture
def start_server(launch_server: Callable[..., Server]) -> Callable[..., Server]:
    """Starts bin/restServer like launch_server and waits until it answers."""

    def _start(*arguments: str) -> Server:
        server = launch_server(*arguments)
        _wait_until_answering(server)
        return server

    return _start


@pytest.mark.parametrize("action", ["run", "noDaemon"])
def test_rest_server_foreground_answers_status_over_tls(
    start_server: Callable[..., Server], action: str
) -> None:
    server = start_server(action)

    status, body = server.get("/status")

    assert status == 200
    assert json.loads(body)["status"] == "ok"


@pytest.mark.parametrize("action", ["run", "noDaemon"])
def test_rest_server_foreground_ends_with_0_on_sigterm(
    start_server: Callable[..., Server], action: str
) -> None:
    server = start_server(action)

    returncode, _ = server.stop()

    assert returncode == 0


def test_rest_server_run_logs_to_stdout_and_the_log_files(
    start_server: Callable[..., Server],
) -> None:
    server = start_server("run")
    server.get("/status")

    _, output = server.stop()

    server_log = (server.logdir / "restServer.log").read_text()
    access_log = (server.logdir / "restServer_access.log").read_text()
    assert "Application startup complete" in server_log
    assert "GET /status" in access_log
    assert "Application startup complete" in output
    assert "GET /status" in output


def test_rest_server_no_daemon_warns_that_it_is_deprecated(
    start_server: Callable[..., Server],
) -> None:
    server = start_server("noDaemon")

    _, output = server.stop()

    assert "restServer noDaemon is deprecated, use restServer run" in output


def test_rest_server_run_with_a_key_of_another_certificate_ends_with_1(
    launch_server: Callable[..., Server], tmp_path: Path
) -> None:
    other = tmp_path / "other"
    other.mkdir()
    keyfile, _ = _write_certificate(other)
    _, certfile = _write_certificate(tmp_path)

    server = launch_server("run", keyfile=keyfile, certfile=certfile)
    try:
        returncode = server.process.wait(timeout=60)
    except subprocess.TimeoutExpired:
        pytest.fail(f"restServer still runs:\n{server.end()}")

    assert returncode == 1
    assert "restServer_keyfile" in server.output()


def test_rest_server_run_debug_logs_only_dbimport_and_uvicorn(
    start_server: Callable[..., Server],
) -> None:
    server = start_server("run", "--debug")
    server.get("/status")
    server.stop()

    server_log = (server.logdir / "restServer.log").read_text()
    loggers = set(LOG_LINE.findall(server_log))
    assert "uvicorn.error" in loggers
    assert {
        name
        for name in loggers
        if name not in ("restServer", "root") and not name.startswith("uvicorn")
    } == set()
