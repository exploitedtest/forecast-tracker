"""Verify the samples/polls distinction in the extremes query."""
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
        [(run_id, 39.7456, -97.0892, "2026-06-10T18:00:00+00:00", 30.0, temp, "F")],
    )


def test_extremes_counts_polls_and_distinct_generations(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    # Two polls observed the same provider generation (no NWS update between
    # polls), a third observed a new generation with a revised temperature.
    _insert_run(db_path, "gen-1", "2026-06-09T00:00:00+00:00", 80.0)
    _insert_run(db_path, "gen-1", "2026-06-09T01:00:00+00:00", 80.0)
    _insert_run(db_path, "gen-2", "2026-06-09T02:00:00+00:00", 84.0)

    result = db.query_extremes(db_path, 39.7456, -97.0892, "2026-06-10T18:00:00+00:00")
    assert result["polls"] == 3
    assert result["samples"] == 2  # distinct forecast generations
    assert (result["lowest"], result["highest"]) == (80.0, 84.0)


def test_missing_data_returns_zero_counts(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)
    result = db.query_extremes(db_path, 39.7456, -97.0892, "2030-01-01T05:00:00+00:00")
    assert result["polls"] == 0
    assert result["samples"] == 0
    assert result["highest"] is None


def test_prune_removes_old_runs_and_their_forecasts(tmp_path):
    db_path = str(tmp_path / "test.db")
    db.init_db(db_path)

    _insert_run(db_path, "gen-old", "2026-05-01T00:00:00+00:00", 70.0)
    _insert_run(db_path, "gen-new", "2026-06-09T00:00:00+00:00", 80.0)

    pruned = db.prune_older_than(db_path, "2026-06-01T00:00:00+00:00")
    assert pruned == 1

    result = db.query_extremes(db_path, 39.7456, -97.0892, "2026-06-10T18:00:00+00:00")
    assert result["polls"] == 1
    assert (result["lowest"], result["highest"]) == (80.0, 80.0)
