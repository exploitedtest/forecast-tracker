"""Offline config audit: dedupe counting and cadence feasibility, no network."""
import json

import pytest

from app import config_audit


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for var in (
        "POLL_INTERVAL_MINUTES", "NWS_REQUESTS_PER_SECOND", "POINTS_REFRESH_HOURS",
        "CONFIG_PATH",
    ):
        monkeypatch.delenv(var, raising=False)


def write_cfg(tmp_path, data):
    path = tmp_path / "config.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return str(path)


def test_counts_duplicates_after_normalization(tmp_path):
    path = write_cfg(tmp_path, {
        "locations": [
            {"lat": "39.7456", "lon": "-97.0892"},
            {"lat": "39.74560", "lon": "-97.08920"},  # same after 4-dp normalize
            {"lat": "40.0", "lon": "-97.0"},
        ],
    })
    report = config_audit.audit(path)
    assert report.raw_count == 3
    assert report.unique_count == 2
    assert report.duplicates == 1


def test_reports_request_and_row_budget(tmp_path):
    path = write_cfg(tmp_path, {
        "poll_interval_minutes": 60,
        "locations": [{"lat": "39.7456", "lon": "-97.0892"}],
    })
    report = config_audit.audit(path)
    # 1 location, hourly cadence: 1 fetch/hour, 72 forecast-hour observations/hour,
    # but only ~1 new SQL summary row/hour (the window advances one hour).
    assert report.hourly_fetch_reqs_per_hour == pytest.approx(1.0)
    assert report.observations_per_hour == pytest.approx(72.0)
    assert report.summary_rows_per_hour == pytest.approx(1.0)
    assert report.feasible is True


def test_flags_infeasible_cadence(tmp_path, monkeypatch):
    monkeypatch.setenv("NWS_REQUESTS_PER_SECOND", "0.001")
    path = write_cfg(tmp_path, {
        "poll_interval_minutes": 1,
        "locations": [{"lat": "39.7456", "lon": "-97.0892"}],
    })
    report = config_audit.audit(path)
    assert report.feasible is False
    assert config_audit.main([path]) == 1  # non-zero exit gates CI


def test_main_reports_and_exits_zero_when_feasible(tmp_path, capsys):
    path = write_cfg(tmp_path, {
        "poll_interval_minutes": 60,
        "locations": [{"lat": "39.7456", "lon": "-97.0892"}],
    })
    assert config_audit.main([path]) == 0
    assert "Config audit" in capsys.readouterr().out
