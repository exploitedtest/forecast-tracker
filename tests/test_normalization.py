from datetime import datetime, timezone

from app.config import normalize_coord
from app import poller
from app.poller import floor_hour, jittered_interval_seconds, lead_time_hours, parse_utc


def test_normalize_coord_accepts_strings_and_rounds():
    assert normalize_coord("39.7456") == 39.7456
    assert normalize_coord(-97.08923) == -97.0892
    assert normalize_coord("39.74560000") == normalize_coord(39.7456)


def test_parse_utc_converts_offset():
    dt = parse_utc("2026-06-09T13:00:00-05:00")
    assert dt == datetime(2026, 6, 9, 18, 0, tzinfo=timezone.utc)


def test_floor_hour_truncates():
    dt = parse_utc("2026-06-09T13:45:30+00:00")
    assert floor_hour(dt).isoformat() == "2026-06-09T13:00:00+00:00"


def test_lead_time_hours():
    generated = parse_utc("2026-06-09T12:00:00+00:00")
    target = parse_utc("2026-06-10T18:00:00+00:00")
    assert lead_time_hours(target, generated) == 30.0


def test_jittered_interval_seconds_adds_bounded_jitter(monkeypatch):
    monkeypatch.setattr(poller.random, "uniform", lambda low, high: high)
    assert jittered_interval_seconds(600) == 660.0

    monkeypatch.setattr(poller.random, "uniform", lambda low, high: low)
    assert jittered_interval_seconds(600) == 540.0

    assert jittered_interval_seconds(0) == 0.0
