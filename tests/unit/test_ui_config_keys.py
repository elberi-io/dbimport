"""The UI has a text for every configuration key the REST API shows
(config_keys, ADR-0003).

The UI types of the keys come from the OpenAPI schema; the texts in
infoTexts.json are written by hand, so a key added to config_keys fails
here until the UI has its text.
"""

import json
from pathlib import Path

from dbimport.config_db.config_keys import KEYS

UI_SRC = Path(__file__).resolve().parents[2] / "ui" / "src"
REST_KEYS = {key.name for key in KEYS if key.rest}


def test_ui_info_texts_have_a_text_for_every_rest_key() -> None:
    texts = json.loads((UI_SRC / "infoTexts.json").read_text(encoding="utf-8"))

    assert set(texts["configuration"]["global"]) == REST_KEYS
