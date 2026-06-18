"""Verify v2 summary projection: counts, dedupe, idempotency, epoch storage."""
import sqlite3
import time

import pytest

from app import db

LAT, LON = 39.7456, -97.0892
HOUR = "2026-06-10T18:00:00+00:00"


def _obs(event_id, *, gen, temp, retrieved=None, target=HOUR, unit="F",
         status="ok", payload_hash=None):
    return db.Observation(
        event_id=event_id,
        source_type="nws_hourly_forecast",
        lat=LAT,
        lon=LON,
        retrieved_at=retrieved or gen or "2026-06-09T00:00:00+00:00",
        forecast_generated_at=gen,
        grid_ref="TOP/32,81",
        payload_hash=payload_hash or event_id,
        raw_payload_ref=f"chunk#{event_id}",
        status=status,
        error=None if status == "ok" else "boom",
        forecast_rows=[(target, temp, unit)] if status == "ok" else [],
    )


def _project(db_path, *obs):
    return db.project_observations(db_path, list(obs))


def test_poll_count_rises_per_poll_sample_count_per_generation(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)

    # Two polls of the SAME generation, then a third with a NEW generation.
    _project(db_path, _obs("e1", gen="2026-06-09T00:00:00+00:00", temp=80.0))
    _project(db_path, _obs("e2", gen="2026-06-09T00:00:00+00:00", temp=80.0))
    _project(db_path, _obs("e3", gen="2026-06-09T02:00:00+00:00", temp=84.0))

    result = db.query_extremes(db_path, LAT, LON, HOUR)
    assert result["polls"] == 3        # one per poll
    assert result["samples"] == 2      # distinct generations
    assert (result["lowest"], result["highest"]) == (80.0, 84.0)
    assert result["unit"] == "F"


def test_missing_data_returns_zero_counts(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)
    result = db.query_extremes(db_path, LAT, LON, "2030-01-01T05:00:00+00:00")
    assert result["polls"] == 0
    assert result["samples"] == 0
    assert result["highest"] is None


def test_duplicate_event_id_is_idempotent(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)

    first = _project(db_path, _obs("dup", gen="2026-06-09T00:00:00+00:00", temp=80.0))
    second = _project(db_path, _obs("dup", gen="2026-06-09T00:00:00+00:00", temp=80.0))

    assert first == (1, 0)
    assert second == (0, 1)            # inserted 0, skipped 1
    result = db.query_extremes(db_path, LAT, LON, HOUR)
    assert result["polls"] == 1        # not double-counted


def test_failed_poll_recorded_without_stats(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)

    _project(db_path, _obs("err1", gen=None, temp=None, status="error"))

    with sqlite3.connect(db_path) as conn:
        status = conn.execute("SELECT status FROM poll_runs").fetchone()[0]
        stats = conn.execute("SELECT COUNT(*) FROM forecast_hour_stats").fetchone()[0]
    assert status == "error"
    assert stats == 0


def test_timestamps_stored_as_epoch_and_returned_as_iso(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)

    _project(db_path, _obs("e1", gen="2026-06-09T20:30:15-04:00",
                           retrieved="2026-06-09T23:59:59Z", temp=70.0))

    with sqlite3.connect(db_path) as conn:
        retrieved_at, generated_at = conn.execute(
            "SELECT retrieved_at, forecast_generated_at FROM poll_runs"
        ).fetchone()
    assert isinstance(retrieved_at, int)          # epoch storage
    assert db._epoch_to_iso(retrieved_at) == "2026-06-09T23:59:59+00:00"
    assert db._epoch_to_iso(generated_at) == "2026-06-10T00:30:15+00:00"
    # latest_retrieved_at converts back to canonical ISO for scheduler resume.
    assert db.latest_retrieved_at(db_path, LAT, LON) == "2026-06-09T23:59:59+00:00"


def test_offset_target_hour_queried_with_equivalent_utc(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)
    _project(db_path, _obs("e1", gen="2026-06-09T00:00:00+00:00", temp=82.0,
                           target="2026-06-10T13:00:00-05:00"))
    result = db.query_extremes(db_path, LAT, LON, "2026-06-10T18:00:00Z")
    assert result["polls"] == 1
    assert (result["lowest"], result["highest"]) == (82.0, 82.0)


def test_naive_timestamps_raise_value_error(tmp_path):
    from datetime import datetime
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)
    with pytest.raises(ValueError):
        _project(db_path, db.Observation(
            event_id="e", source_type="s", lat=LAT, lon=LON,
            retrieved_at=datetime(2026, 6, 9), forecast_generated_at=None,
            grid_ref=None, payload_hash="h", raw_payload_ref=None,
            status="ok", error=None, forecast_rows=[]))
    with pytest.raises(ValueError):
        db.query_extremes(db_path, LAT, LON, "2026-06-10T18:00:00")


def test_init_db_refuses_incompatible_existing_database(tmp_path):
    db_path = str(tmp_path / "old.db")
    # Simulate a pre-v2 DB: a table exists but user_version is still 0.
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE poll_runs (x)")
    with pytest.raises(db.SchemaVersionError):
        db.init_db(db_path)


def test_grid_cache_persists_and_reloads(tmp_path):
    db_path = str(tmp_path / "f.db")
    db.init_db(db_path)
    db.GridCache(db_path).put(
        db.GridMapping("39.7456,-97.0892", "https://x/forecast/hourly", "TOP/32,81", 1000.0)
    )
    mapping = db.GridCache(db_path).load().get("39.7456,-97.0892")
    assert mapping is not None
    assert mapping.grid_ref == "TOP/32,81"


def test_grid_mapping_freshness_uses_ttl():
    mapping = db.GridMapping("k", "u", "g", resolved_at=1000.0)
    assert mapping.is_fresh(100, now=1050.0) is True
    assert mapping.is_fresh(100, now=1200.0) is False
    assert db.GridMapping("k", "u", "g", time.time()).is_fresh(60) is True
