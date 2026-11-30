import os
import subprocess
import sys
from pathlib import Path

import pytest

BIN = Path(__file__).resolve().parents[2] / "bin"


@pytest.mark.parametrize(
    ("launcher", "unit"),
    [("restServer", "dbimport-rest-server"), ("mainServer", "dbimport-main-server")],
)
@pytest.mark.parametrize("action", ["start", "stop", "restart", "status"])
def test_server_daemon_action_ends_with_1_and_names_the_unit(
    launcher: str, unit: str, action: str
) -> None:
    result = subprocess.run(
        [sys.executable, str(BIN / launcher), action],
        capture_output=True,
        text=True,
        timeout=60,
        env=os.environ.copy(),
        check=False,
    )

    assert result.returncode == 1
    assert f"{launcher} run" in result.stderr
    assert f"systemctl {action} {unit}" in result.stderr
