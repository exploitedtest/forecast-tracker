"""Projector: events -> SQL, idempotency, failure routing, error ledger."""
import asyncio
import json
import sqlite3
from dataclasses import replace
from pathlib import Path

from app import db, events, projector
from app.config import Settings

LAT, LON = 39.7456, -97.0892
HOUR = "2026-06-10T18:00:00+00:00"


def make_settings(tmp_path) -> Settings:
    return Settings(
        locations=(),
        poll_interval_minutes=60,
        db_path=str(tmp_path / "forecasts.db"),
        event_dir=str(tmp_path / "events"),
    )


def raw_payload(temp=70):
    return json.dumps({
        "properties": {
            "generatedAt": "2026-06-10T17:00:00+00:00",
            "periods": [
                {"startTime": HOUR, "temperature": temp, "temperatureUnit": "F"}
            ],
        }
    }).encode()


def write_event(settings, event_id, *, raw=None, status="ok"):
    writer = events.EventWriter(settings.event_dir, max_records=1, max_seconds=999)
    record = events.observation_record(
        event_id=event_id,
        location_key=f"{LAT},{LON}",
        lat=LAT,
        lon=LON,
        source_type="nws_hourly_forecast",
        retrieved_at=HOUR,
        forecast_generated_at="2026-06-10T17:00:00+00:00",
        grid_ref="TOP/32,81",
        payload_hash=("h" + event_id) if status == "ok" else None,
        raw=raw,
        status=status,
        error=None if status == "ok" else "boom",
    )
    asyncio.run(writer.append(record))


def test_projects_events_into_sql_and_archives_chunk(tmp_path):
    settings = make_settings(tmp_path)
    db.init_db(settings.db_path)
    write_event(settings, "e1", raw=raw_payload(70))

    assert projector.run_once(settings) == (1, 0, 0)

    result = db.query_extremes(settings.db_path, LAT, LON, HOUR)
    assert result["polls"] == 1
    assert result["highest"] == 70.0
    # Chunk moved out of ready/ into processed/ (the raw archive).
    assert events.iter_ready(settings.event_dir) == []
    assert len(list((Path(settings.event_dir) / "processed").glob("*.ndjson.gz"))) == 1


def test_reprojection_is_idempotent(tmp_path):
    settings = make_settings(tmp_path)
    db.init_db(settings.db_path)

    write_event(settings, "e1", raw=raw_payload(70))
    projector.run_once(settings)

    # Same event_id again (e.g. a re-delivered chunk): must not double-count.
    write_event(settings, "e1", raw=raw_payload(99))
    assert projector.run_once(settings) == (0, 1, 0)

    result = db.query_extremes(settings.db_path, LAT, LON, HOUR)
    assert result["polls"] == 1
    assert result["highest"] == 70.0  # original projection kept


def test_malformed_chunk_routed_to_failed(tmp_path):
    settings = make_settings(tmp_path)
    db.init_db(settings.db_path)
    events.EventWriter(settings.event_dir, max_records=1, max_seconds=1)  # makes dirs
    bad = Path(settings.event_dir) / "ready" / "20260101T000000-bad.ndjson.gz"
    bad.write_bytes(b"not gzip at all")

    inserted, skipped, failed = projector.run_once(settings)
    assert (inserted, skipped, failed) == (0, 0, 1)
    assert len(list((Path(settings.event_dir) / "failed").glob("*"))) == 1
    assert events.iter_ready(settings.event_dir) == []


def test_rebuild_reprojects_archive_into_fresh_db(tmp_path):
    settings = make_settings(tmp_path)
    db.init_db(settings.db_path)

    # Project two events normally (they move to processed/).
    write_event(settings, "e1", raw=raw_payload(70))
    write_event(settings, "e2", raw=raw_payload(90))
    projector.run_once(settings)
    assert events.iter_processed(settings.event_dir)  # archived

    # Rebuild into a brand-new DB from the archive alone.
    rebuilt = str(tmp_path / "rebuilt.db")
    settings2 = replace(settings, db_path=rebuilt)
    db.init_db(rebuilt)
    inserted, skipped, failed = projector.run_rebuild(settings2)
    assert (inserted, failed) == (2, 0)

    result = db.query_extremes(rebuilt, LAT, LON, HOUR)
    assert result["polls"] == 2
    assert (result["lowest"], result["highest"]) == (70.0, 90.0)

    # Re-running the rebuild is idempotent (event_id dedupe).
    assert projector.run_rebuild(settings2) == (0, 2, 0)


def test_failed_poll_event_becomes_error_row(tmp_path):
    settings = make_settings(tmp_path)
    db.init_db(settings.db_path)
    write_event(settings, "err1", raw=None, status="error")

    projector.run_once(settings)

    with sqlite3.connect(settings.db_path) as conn:
        status, stats = conn.execute(
            "SELECT status, (SELECT COUNT(*) FROM forecast_hour_stats) FROM poll_runs"
        ).fetchone()
    assert status == "error"
    assert stats == 0
