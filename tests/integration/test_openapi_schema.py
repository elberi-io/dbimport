"""ui/openapi.json is the OpenAPI schema of the REST server.

The UI builds its REST types from this file (npm run generate-types). It
is generated: after a change to the REST API, regenerate it with
DBIMPORT_UPDATE_OPENAPI=1 and review the diff.
"""

import importlib
import json
import os
from pathlib import Path

SCHEMA_FILE = Path(__file__).resolve().parents[2] / "ui" / "openapi.json"
UPDATE_SCHEMA = os.environ.get("DBIMPORT_UPDATE_OPENAPI") == "1"


def test_openapi_schema_file_matches_the_rest_server(clean_config_db: None) -> None:
    # Imported here: dbimport.server.rest_server connects to the
    # configuration database when it is imported.
    rest_server = importlib.import_module("dbimport.server.rest_server")
    expected = json.dumps(rest_server.app.openapi(), indent=2) + "\n"

    if UPDATE_SCHEMA:
        SCHEMA_FILE.write_text(expected, encoding="utf-8", newline="\n")

    assert SCHEMA_FILE.read_text(encoding="utf-8") == expected, (
        f"{SCHEMA_FILE} is stale; regenerate it with DBIMPORT_UPDATE_OPENAPI=1"
    )
