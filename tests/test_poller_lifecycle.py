"""Verify poll_forever survives a failed poll and unwinds cleanly on cancel."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from app import db, poller
from app.config import Settings


@pytest.fixture
def anyio_backend():
    return "asyncio"


def make_settings(tmp_path) -> Settings:
    settings = Settings(
        lat=39.7456,
        lon=-97.0892,
        poll_interval_minutes=1,
        db_path=str(tmp_path / "test.db"),
    )
    db.init_db(settings.db_path)
    return settings


def insert_poll_run(settings, retrieved_at):
    db.insert_poll_run(
        settings.db_path,
        source_type="nws_hourly_forecast",
        lat=settings.lat,
        lon=settings.lon,
        retrieved_at=retrieved_at,
        forecast_generated_at=None,
        grid_ref=None,
        payload_hash="test",
        raw_payload=b"",
    )


@pytest.mark.anyio
async def test_poll_forever_survives_failure_and_cancels_cleanly(monkeypatch, tmp_path):
    settings = make_settings(tmp_path)

    calls = []

    async def fake_poll_once(settings, client):
        calls.append(len(calls))
        if len(calls) == 1:
            raise RuntimeError("weather.gov exploded")
        return 72

    sleeps_requested = []

    async def instant_sleep(seconds):
        sleeps_requested.append(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(poller, "poll_once", fake_poll_once)

    task = asyncio.create_task(poller.poll_forever(settings, sleep=instant_sleep))

    async def wait_for_polls(n):
        while len(calls) < n:
            await asyncio.sleep(0)

    # The first poll raises; reaching three polls proves the exception was
    # contained rather than fatal. wait_for turns a dead task into a clear
    # failure instead of a hang.
    await asyncio.wait_for(wait_for_polls(3), timeout=5)

    # Every poll, including the failed one, is followed by a jittered sleep
    # within 60s +/- 10% -- no hot-loop retry against weather.gov.
    assert len(sleeps_requested) >= 2
    assert all(54 <= s <= 66 for s in sleeps_requested)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()


@pytest.mark.anyio
async def test_restart_resumes_cadence_from_last_stored_poll(monkeypatch, tmp_path):
    settings = make_settings(tmp_path)
    # Last poll 20s ago with a 60s interval: the restarted poller should wait
    # out the remaining ~40s before its first poll instead of polling now.
    insert_poll_run(
        settings, datetime.now(timezone.utc) - timedelta(seconds=20)
    )

    polls = []

    async def fake_poll_once(settings, client):
        polls.append(len(polls))
        return 72

    sleeps_requested = []

    async def instant_sleep(seconds):
        sleeps_requested.append(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(poller, "poll_once", fake_poll_once)

    task = asyncio.create_task(poller.poll_forever(settings, sleep=instant_sleep))
    while not polls:
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # The catch-up sleep happens before any poll and is the interval remainder
    # (no jitter), so it must come first and land near 40s.
    assert 38 <= sleeps_requested[0] <= 41


@pytest.mark.anyio
async def test_restart_polls_immediately_when_interval_already_elapsed(
    monkeypatch, tmp_path
):
    settings = make_settings(tmp_path)
    insert_poll_run(
        settings, datetime.now(timezone.utc) - timedelta(minutes=5)
    )

    polls = []

    async def fake_poll_once(settings, client):
        polls.append(len(polls))
        return 72

    sleeps_requested = []

    async def instant_sleep(seconds):
        sleeps_requested.append(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(poller, "poll_once", fake_poll_once)

    task = asyncio.create_task(poller.poll_forever(settings, sleep=instant_sleep))
    while not polls:
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # Interval already elapsed: poll happened with no catch-up sleep first.
    assert polls
    assert all(54 <= s <= 66 for s in sleeps_requested)
