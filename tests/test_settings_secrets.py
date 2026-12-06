"""The Matrix access token never leaks through settings rendering or errors."""

import pytest
from agents_common.settings import SettingsError, load_settings

from agents_matrix_connector.settings import BotSettings

pytestmark = pytest.mark.critical

TOKEN = "syt_super_secret_token_value"

BASE_ENV = {
    "MATRIX_DATABASE_URL": "postgresql://u:p@db/x",
    "MATRIX_ORCHESTRATOR_URL": "http://orch:8000",
    "MATRIX_ORCHESTRATOR_TOKEN": "orch-token",
    "MATRIX_HOMESERVER_URL": "https://matrix.example.org/",
    "MATRIX_USER_ID": "@bot:example.org",
    "MATRIX_ACCESS_TOKEN": TOKEN,
}


def test_token_never_rendered(monkeypatch):
    import os

    for key in list(os.environ):
        if key.startswith("MATRIX_"):
            monkeypatch.delenv(key)
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    s = load_settings(BotSettings)
    for text in (repr(s), str(s)):
        assert TOKEN not in text
    monkeypatch.setenv("MATRIX_DEFAULT_POLICY", "maybe")
    with pytest.raises(SettingsError) as exc:
        load_settings(BotSettings)
    assert TOKEN not in str(exc.value)
    assert TOKEN not in repr(exc.value)
    with pytest.raises(Exception) as direct:
        BotSettings()
    assert TOKEN not in str(direct.value)


def test_owner_room_must_be_a_room_id(monkeypatch):
    import os

    for key in list(os.environ):
        if key.startswith("MATRIX_"):
            monkeypatch.delenv(key)
    for key, value in {**BASE_ENV, "MATRIX_OWNER_ROOM": "@alice:hs"}.items():
        monkeypatch.setenv(key, value)
    with pytest.raises(ValueError, match="MATRIX_OWNER_ROOM"):
        load_settings(BotSettings)
