from typing import Any

import pytest

from dbimport.config_db import engine as config_engine
from dbimport.server import daemon


def test_server_reconnect_lets_a_stop_signal_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The SIGTERM handler of mainServer raises SystemExit wherever the main
    # thread is, here while it connects to the configuration database.
    def _stopped(**_kwargs: Any) -> None:
        raise SystemExit(0)

    monkeypatch.setattr(config_engine, "create", _stopped)
    server = daemon.ServerDaemon()
    server.debug_log_level = False

    with pytest.raises(SystemExit):
        server.connect_dbimport_db()
