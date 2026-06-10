import json

import pytest

from app.config import ConfigError, load_settings


@pytest.fixture(autouse=True)
def config_env(monkeypatch):
    monkeypatch.delenv("POLL_INTERVAL_MINUTES", raising=False)
    monkeypatch.delenv("DB_PATH", raising=False)
    monkeypatch.delenv("NWS_USER_AGENT_EMAIL", raising=False)


def write_config(monkeypatch, tmp_path, data):
    path = tmp_path / "config.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setenv("CONFIG_PATH", str(path))


def test_loads_settings_from_config(monkeypatch, tmp_path):
    write_config(
        monkeypatch,
        tmp_path,
        {
            "location": {"lat": "39.7456", "lon": "-97.0892"},
            "poll_interval_minutes": 30,
            "db_path": "data/from-json.db",
        },
    )

    settings = load_settings()

    assert settings.lat == 39.7456
    assert settings.lon == -97.0892
    assert settings.poll_interval_minutes == 30
    assert settings.db_path == "data/from-json.db"


def test_missing_config_file_raises_config_error(monkeypatch, tmp_path):
    monkeypatch.setenv("CONFIG_PATH", str(tmp_path / "missing.json"))

    with pytest.raises(ConfigError, match="Config file not found"):
        load_settings()


def test_invalid_json_raises_config_error(monkeypatch, tmp_path):
    path = tmp_path / "config.json"
    path.write_text("{not json", encoding="utf-8")
    monkeypatch.setenv("CONFIG_PATH", str(path))

    with pytest.raises(ConfigError, match="Invalid JSON"):
        load_settings()


@pytest.mark.parametrize(
    "cfg",
    [
        {},
        {"location": {"lon": "-97.0892"}},
        {"location": {"lat": "north", "lon": "-97.0892"}},
    ],
)
def test_missing_or_non_numeric_location_raises_config_error(
    monkeypatch, tmp_path, cfg
):
    write_config(monkeypatch, tmp_path, cfg)

    with pytest.raises(ConfigError, match="location.lat and location.lon"):
        load_settings()


def test_out_of_range_coordinates_raise_config_error(monkeypatch, tmp_path):
    write_config(monkeypatch, tmp_path, {"location": {"lat": "91", "lon": "0"}})

    with pytest.raises(ConfigError, match="out of range"):
        load_settings()


def test_env_overrides_take_precedence(monkeypatch, tmp_path):
    write_config(
        monkeypatch,
        tmp_path,
        {
            "location": {"lat": "39.7456", "lon": "-97.0892"},
            "poll_interval_minutes": 60,
            "db_path": "data/from-json.db",
        },
    )
    monkeypatch.setenv("POLL_INTERVAL_MINUTES", "5")
    monkeypatch.setenv("DB_PATH", "data/from-env.db")
    monkeypatch.setenv("NWS_USER_AGENT_EMAIL", "ops@example.com")

    settings = load_settings()

    assert settings.poll_interval_minutes == 5
    assert settings.db_path == "data/from-env.db"
    assert settings.user_agent_email == "ops@example.com"
