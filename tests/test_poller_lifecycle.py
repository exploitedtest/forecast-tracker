"""Verify poll_forever survives a failed poll and unwinds cleanly on cancel."""
import asyncio

import pytest

from app import poller
from app.config import Settings


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
async def test_poll_forever_survives_failure_and_cancels_cleanly(monkeypatch, tmp_path):
    settings = Settings(
        lat=39.7456,
        lon=-97.0892,
        poll_interval_minutes=1,
        db_path=str(tmp_path / "test.db"),
    )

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
