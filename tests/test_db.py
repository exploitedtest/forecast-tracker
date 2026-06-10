"""Verify DB storage invariants and the extremes query."""
import sqlite3
from datetime import datetime

import pytest

from app import db


def _insert_run(db_path, generated_at, retrieved_at, temp, payload=b"x"):
    run_id = db.insert_poll_run(
        db_path,
        source_type="nws_hourly_forecast",
        lat=39.7456,
        lon=-97.0892,
        retrieved_at=retrieved_at,
        forecast_generated_at=generated_at,
        grid_ref="TOP/32,81",
        payload_hash=str(hash(payload)),
        raw_payload=payload,
    )
    db.insert_forecasts(
        db_path,
        [
            (
                run_id,
                39.7456,
                -97.0892,
                "2026-06-10T18:00:00+00:00",
                "2026-06-10T18:00:00+00:00",
                30.0,
                temp,
                "F",
            )
        ],
    )


def test_extremes_counts_polls_and_distinct_generations(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    # Two polls observed the same provider generation (no NWS update between
    # polls), a third observed a new generation with a revised temperature.
    _insert_run(
        db_path, "2026-06-09T00:00:00+00:00", "2026-06-09T00:00:00+00:00", 80.0
    )
    _insert_run(
        db_path, "2026-06-09T00:00:00+00:00", "2026-06-09T01:00:00+00:00", 80.0
    )
    _insert_run(
        db_path, "2026-06-09T02:00:00+00:00", "2026-06-09T02:00:00+00:00", 84.0
    )

    result = db.query_extremes(
        db_path, 39.7456, -97.0892, "2026-06-10T18:00:00+00:00"
    )
    assert result["polls"] == 3
    assert result["samples"] == 2  # distinct forecast generations
    assert (result["lowest"], result["highest"]) == (80.0, 84.0)


def test_missing_data_returns_zero_counts(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)
    result = db.query_extremes(
        db_path, 39.7456, -97.0892, "2030-01-01T05:00:00+00:00"
    )
    assert result["polls"] == 0
    assert result["samples"] == 0
    assert result["highest"] is None


def test_poll_run_timestamps_are_stored_as_canonical_utc(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    run_id = db.insert_poll_run(
        db_path,
        source_type="nws_hourly_forecast",
        lat=39.7456,
        lon=-97.0892,
        retrieved_at="2026-06-09T23:59:59Z",
        forecast_generated_at="2026-06-09T20:30:15-04:00",
        grid_ref="TOP/32,81",
        payload_hash="abc",
        raw_payload=b"x",
    )

    with sqlite3.connect(db_path) as conn:
        retrieved_at, forecast_generated_at = conn.execute(
            """
            SELECT retrieved_at, forecast_generated_at
            FROM poll_runs
            WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()

    assert retrieved_at == "2026-06-09T23:59:59+00:00"
    assert forecast_generated_at == "2026-06-10T00:30:15+00:00"


def test_offset_target_hour_can_be_queried_with_equivalent_utc(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    run_id = db.insert_poll_run(
        db_path,
        source_type="nws_hourly_forecast",
        lat=39.7456,
        lon=-97.0892,
        retrieved_at="2026-06-09T00:00:00+00:00",
        forecast_generated_at="2026-06-09T00:00:00+00:00",
        grid_ref="TOP/32,81",
        payload_hash="abc",
        raw_payload=b"x",
    )
    db.insert_forecasts(
        db_path,
        [
            (
                run_id,
                39.7456,
                -97.0892,
                "2026-06-10T13:00:00-05:00",
                "2026-06-10T13:00:00-05:00",
                30.0,
                82.0,
                "F",
            )
        ],
    )

    result = db.query_extremes(
        db_path, 39.7456, -97.0892, "2026-06-10T18:00:00Z"
    )
    assert result["polls"] == 1
    assert (result["lowest"], result["highest"]) == (82.0, 82.0)


def test_naive_timestamps_raise_value_error(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    with pytest.raises(ValueError):
        db.insert_poll_run(
            db_path,
            source_type="nws_hourly_forecast",
            lat=39.7456,
            lon=-97.0892,
            retrieved_at=datetime(2026, 6, 9, 0, 0, 0),
            forecast_generated_at=None,
            grid_ref="TOP/32,81",
            payload_hash="abc",
            raw_payload=b"x",
        )

    run_id = db.insert_poll_run(
        db_path,
        source_type="nws_hourly_forecast",
        lat=39.7456,
        lon=-97.0892,
        retrieved_at="2026-06-09T00:00:00+00:00",
        forecast_generated_at=None,
        grid_ref="TOP/32,81",
        payload_hash="abc",
        raw_payload=b"x",
    )

    with pytest.raises(ValueError):
        db.insert_forecasts(
            db_path,
            [
                (
                    run_id,
                    39.7456,
                    -97.0892,
                    "2026-06-10T18:00:00",
                    "2026-06-10T18:00:00",
                    30.0,
                    82.0,
                    "F",
                )
            ],
        )

    with pytest.raises(ValueError):
        db.query_extremes(db_path, 39.7456, -97.0892, "2026-06-10T18:00:00")


def test_partial_period_keeps_exact_start_and_floored_bucket(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    run_id = db.insert_poll_run(
        db_path,
        source_type="nws_hourly_forecast",
        lat=39.7456,
        lon=-97.0892,
        retrieved_at="2026-06-10T18:40:00+00:00",
        forecast_generated_at="2026-06-10T18:35:00+00:00",
        grid_ref="TOP/32,81",
        payload_hash="abc",
        raw_payload=b"x",
    )
    # A partial first period: starts mid-hour, filed under the containing hour.
    db.insert_forecasts(
        db_path,
        [
            (
                run_id,
                39.7456,
                -97.0892,
                "2026-06-10T18:00:00+00:00",
                "2026-06-10T13:40:00-05:00",  # offset form of 18:40 UTC
                0.08,
                75.0,
                "F",
            )
        ],
    )

    with sqlite3.connect(db_path) as conn:
        target_hour, period_start = conn.execute(
            "SELECT target_hour, period_start FROM forecasts WHERE run_id = ?",
            (run_id,),
        ).fetchone()

    assert target_hour == "2026-06-10T18:00:00+00:00"
    assert period_start == "2026-06-10T18:40:00+00:00"  # canonical UTC, full precision

    # Partial periods are identifiable in SQL without touching raw payloads.
    with sqlite3.connect(db_path) as conn:
        (partial_count,) = conn.execute(
            "SELECT COUNT(*) FROM forecasts WHERE period_start != target_hour"
        ).fetchone()
    assert partial_count == 1


def test_forecast_run_id_enforces_foreign_key(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    with pytest.raises(sqlite3.IntegrityError):
        db.insert_forecasts(
            db_path,
            [
                (
                    999,
                    39.7456,
                    -97.0892,
                    "2026-06-10T18:00:00+00:00",
                    "2026-06-10T18:00:00+00:00",
                    30.0,
                    82.0,
                    "F",
                )
            ],
        )
