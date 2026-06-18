import json

import pytest

from app.config import (
    ConfigError,
    LiveConfig,
    Location,
    bootstrap_settings,
    load_settings,
)


@pytest.fixture(autouse=True)
def config_env(monkeypatch):
    monkeypatch.delenv("POLL_INTERVAL_MINUTES", raising=False)
    monkeypatch.delenv("DB_PATH", raising=False)
    monkeypatch.delenv("NWS_USER_AGENT_EMAIL", raising=False)
    monkeypatch.delenv("CONFIG_PATH", raising=False)


def write_config(monkeypatch, tmp_path, data):
    path = tmp_path / "config.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setenv("CONFIG_PATH", str(path))
    return path


def test_loads_single_location_from_config(monkeypatch, tmp_path):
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

    assert settings.locations == (Location(39.7456, -97.0892),)
    assert settings.poll_interval_minutes == 30
    assert settings.db_path == "data/from-json.db"


def test_loads_multiple_locations_in_order(monkeypatch, tmp_path):
    write_config(
        monkeypatch,
        tmp_path,
        {
            "locations": [
                {"lat": "39.7456", "lon": "-97.0892"},
                {"lat": "40.7128", "lon": "-74.0060"},
            ],
        },
    )

    settings = load_settings()

    assert settings.locations == (
        Location(39.7456, -97.0892),
        Location(40.7128, -74.0060),
    )


def test_duplicate_locations_are_collapsed(monkeypatch, tmp_path):
    write_config(
        monkeypatch,
        tmp_path,
        {
            "locations": [
                {"lat": "39.7456", "lon": "-97.0892"},
                {"lat": "39.7456", "lon": "-97.0892"},
            ],
        },
    )

    assert load_settings().locations == (Location(39.7456, -97.0892),)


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


def test_empty_locations_array_raises_config_error(monkeypatch, tmp_path):
    write_config(monkeypatch, tmp_path, {"locations": []})

    with pytest.raises(ConfigError, match="non-empty array"):
        load_settings()


@pytest.mark.parametrize(
    "cfg",
    [
        {},
        {"location": {"lon": "-97.0892"}},
        {"location": {"lat": "north", "lon": "-97.0892"}},
        {"locations": [{"lat": "39.7", "lon": "-97.0"}, {"lat": "x", "lon": "0"}]},
    ],
)
def test_missing_or_non_numeric_location_raises_config_error(
    monkeypatch, tmp_path, cfg
):
    write_config(monkeypatch, tmp_path, cfg)

    with pytest.raises(ConfigError, match="numeric lat and lon"):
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


def test_bootstrap_settings_falls_back_to_no_locations_on_bad_config(
    monkeypatch, tmp_path
):
    """A broken config must not crash startup: bootstrap returns infra defaults
    with no locations so the poller can recover once the file is valid."""
    monkeypatch.setenv("CONFIG_PATH", str(tmp_path / "missing.json"))
    monkeypatch.setenv("DB_PATH", "data/boot.db")

    settings = bootstrap_settings()

    assert settings.locations == ()
    assert settings.db_path == "data/boot.db"
    assert settings.poll_interval_minutes == 60


def test_live_config_keeps_previous_settings_on_invalid_reload(
    monkeypatch, tmp_path
):
    """A partial/invalid save during reload is ignored, not fatal: the previous
    good settings stay in place and refresh() reports failure."""
    path = write_config(
        monkeypatch, tmp_path, {"locations": [{"lat": "39.7456", "lon": "-97.0892"}]}
    )
    config = LiveConfig(load_settings(), config_path=str(path))
    original = config.settings

    # Simulate an editor mid-save: truncated JSON on disk.
    path.write_text('{"locations": [{"lat": "40.71"', encoding="utf-8")

    assert config.refresh() is False
    assert config.settings == original  # unchanged, last-known-good retained


def test_live_config_picks_up_completed_save(monkeypatch, tmp_path):
    """Once the save completes and the file is valid again, refresh() applies the
    new locations -- the recovery half of the partial-save story."""
    path = write_config(
        monkeypatch, tmp_path, {"locations": [{"lat": "39.7456", "lon": "-97.0892"}]}
    )
    config = LiveConfig(load_settings(), config_path=str(path))

    path.write_text('{"truncated', encoding="utf-8")
    assert config.refresh() is False

    path.write_text(
        json.dumps({"locations": [{"lat": "40.7128", "lon": "-74.0060"}]}),
        encoding="utf-8",
    )
    assert config.refresh() is True
    assert config.settings.locations == (Location(40.7128, -74.0060),)


def test_live_config_pins_db_path_across_reloads(monkeypatch, tmp_path):
    """db_path is read once at startup; a reload must not swap the open DB out
    from under the running process."""
    path = write_config(
        monkeypatch,
        tmp_path,
        {"db_path": "data/original.db", "location": {"lat": "39.7", "lon": "-97.0"}},
    )
    config = LiveConfig(load_settings(), config_path=str(path))

    path.write_text(
        json.dumps(
            {"db_path": "data/changed.db", "location": {"lat": "40.7", "lon": "-74.0"}}
        ),
        encoding="utf-8",
    )
    config.refresh()

    assert config.settings.db_path == "data/original.db"
    assert config.settings.locations == (Location(40.7, -74.0),)
