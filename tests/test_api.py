"""Endpoint-level tests for /forecasts/extremes (400/404/200 paths)."""
import pytest
from fastapi.testclient import TestClient

from app import db
from app.config import Settings
from app.main import app

LAT, LON = 39.7456, -97.0892


@pytest.fixture
def client(tmp_path):
    """TestClient with real settings and an isolated database.

    Instantiated without a context manager so lifespan (and the poller)
    never runs; app.state is populated directly instead.
    """
    settings = Settings(
        lat=LAT,
        lon=LON,
        poll_interval_minutes=60,
        db_path=str(tmp_path / "test.db"),
    )
    db.init_db(settings.db_path)
    app.state.settings = settings
    return TestClient(app)


def _store_forecast(db_path, temp):
    run_id = db.insert_poll_run(
        db_path,
        source_type="nws_hourly_forecast",
        lat=LAT,
        lon=LON,
        retrieved_at="2026-06-09T00:00:00+00:00",
        forecast_generated_at="2026-06-09T00:00:00+00:00",
        grid_ref="TOP/32,81",
        payload_hash=f"hash-{temp}",
        raw_payload=b"x",
    )
    db.insert_forecasts(
        db_path,
        [(run_id, LAT, LON, "2026-06-10T18:00:00+00:00",
          "2026-06-10T18:00:00+00:00", 42.0, temp, "F")],
    )


def test_non_numeric_coordinates_return_400(client):
    resp = client.get(
        "/forecasts/extremes",
        params={"lat": "north", "lon": "a bit west", "date": "2026-06-10", "hour": 18},
    )
    assert resp.status_code == 400
    assert "numeric" in resp.json()["detail"]


def test_untracked_location_returns_400(client):
    resp = client.get(
        "/forecasts/extremes",
        params={"lat": "40.0000", "lon": "-97.0892", "date": "2026-06-10", "hour": 18},
    )
    assert resp.status_code == 400
    assert "only tracks" in resp.json()["detail"]


def test_no_recorded_data_returns_404(client):
    resp = client.get(
        "/forecasts/extremes",
        params={"lat": "39.7456", "lon": "-97.0892", "date": "2030-01-01", "hour": 5},
    )
    assert resp.status_code == 404


def test_invalid_hour_and_date_are_rejected_by_validation(client):
    resp = client.get(
        "/forecasts/extremes",
        params={"lat": "39.7456", "lon": "-97.0892", "date": "2026-06-10", "hour": 24},
    )
    assert resp.status_code == 422

    resp = client.get(
        "/forecasts/extremes",
        params={"lat": "39.7456", "lon": "-97.0892", "date": "not-a-date", "hour": 18},
    )
    assert resp.status_code == 422


def test_recorded_extremes_return_200(client):
    db_path = app.state.settings.db_path
    _store_forecast(db_path, 80.0)
    _store_forecast(db_path, 84.0)

    resp = client.get(
        "/forecasts/extremes",
        params={"lat": "39.7456", "lon": "-97.0892", "date": "2026-06-10", "hour": 18},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["location"] == {"lat": LAT, "lon": LON}
    assert body["target_hour_utc"] == "2026-06-10T18:00:00+00:00"
    assert (body["lowest"], body["highest"]) == (80.0, 84.0)
    assert body["unit"] == "F"
    assert body["polls"] == 2
    assert body["samples"] == 1  # same provider generation timestamp
