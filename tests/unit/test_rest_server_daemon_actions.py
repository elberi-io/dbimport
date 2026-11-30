import os
import subprocess
import sys
from pathlib import Path

import pytest

REST_SERVER = Path(__file__).resolve().parents[2] / "bin" / "restServer"


@pytest.mark.parametrize("action", ["start", "stop", "restart", "status"])
def test_rest_server_daemon_action_ends_with_1_and_names_the_unit(
    action: str,
) -> None:
    result = subprocess.run(
        [sys.executable, str(REST_SERVER), action],
        capture_output=True,
        text=True,
        timeout=60,
        env=os.environ.copy(),
        check=False,
    )

    assert result.returncode == 1
    assert "restServer run" in result.stderr
    assert f"systemctl {action} dbimport-rest-server" in result.stderr
