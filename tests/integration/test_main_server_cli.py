import contextlib
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.configdb import REPO_ROOT

MAIN_SERVER = REPO_ROOT / "bin" / "mainServer"
STARTED = "Server startup completed"


@dataclass
class Server:
    process: subprocess.Popen[bytes]
    logdir: Path
    output_file: Path

    def output(self) -> str:
        return self.output_file.read_text()

    def stop(self) -> int:
        """Sends SIGTERM and returns the exit code."""
        self.process.send_signal(signal.SIGTERM)
        return self.process.wait(timeout=60)

    def end(self) -> str:
        """Kills the process group and returns the output."""
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait()
        return self.output()


def _wait_until_started(server: Server) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if server.process.poll() is not None:
            pytest.fail(f"mainServer ended early:\n{server.end()}")
        if STARTED in server.output():
            return
        time.sleep(0.5)
    pytest.fail(f"mainServer did not start within 60 seconds:\n{server.end()}")


@pytest.fixture
def start_server(
    clean_config_db: None, tmp_path: Path
) -> Iterator[Callable[..., Server]]:
    """Starts bin/mainServer with the arguments and one DistCP thread and
    waits for its startup line; the server is killed after the test if it
    still runs."""
    started: list[Server] = []

    def _start(*arguments: str) -> Server:
        settings = {
            "DBIMPORT_SERVER__LOGDIR": str(tmp_path),
            "DBIMPORT_SERVER__DISTCP_THREADS": "1",
            "DBIMPORT_SERVER__DISTCP_SEPARATE_LOGS": "false",
        }
        # A file, not a pipe: a pipe nobody reads blocks a server that
        # writes much.
        output_file = tmp_path / f"output-{len(started)}.txt"
        with output_file.open("wb") as output:
            process = subprocess.Popen(
                [sys.executable, str(MAIN_SERVER), *arguments],
                env={**os.environ, **settings},
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        server = Server(process, tmp_path, output_file)
        started.append(server)
        _wait_until_started(server)
        return server

    yield _start
    for server in started:
        server.end()


def test_main_server_no_daemon_logs_to_stdout_and_the_log_file(
    start_server: Callable[..., Server],
) -> None:
    server = start_server("noDaemon")

    server.stop()

    assert STARTED in (server.logdir / "dbimport_server.log").read_text()
    assert STARTED in server.output()


def test_main_server_no_daemon_ends_with_0_on_sigterm(
    start_server: Callable[..., Server],
) -> None:
    server = start_server("noDaemon")

    returncode = server.stop()

    assert returncode == 0
