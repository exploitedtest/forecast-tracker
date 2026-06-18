"""Scheduler: hash-phase spread, one-job-per-location, backoff, and a live run."""
import asyncio
import collections

import pytest

from app import db, events, scheduler
from app.config import LiveConfig, Location, Settings
from app.nws import HourlyForecast

L1 = Location(39.7456, -97.0892)
L2 = Location(40.7128, -74.0060)


# --------------------------------------------------------------------------- #
# Pure Schedule data structure
# --------------------------------------------------------------------------- #


def test_hash_phase_spreads_locations_across_interval():
    phases = [scheduler.hash_phase_seconds(str(i), 3600) for i in range(10_000)]
    assert all(0 <= p < 3600 for p in phases)
    # Every 6-minute decile of the hour gets populated -> not clustered.
    deciles = collections.Counter(int(p // 360) for p in phases)
    assert len(deciles) == 10
    # Stable: same key -> same phase.
    assert scheduler.hash_phase_seconds("abc", 3600) == scheduler.hash_phase_seconds("abc", 3600)


def test_reconcile_adds_and_removes_locations():
    s = scheduler.Schedule()
    s.reconcile([L1, L2], initial_due=lambda loc: 0.0)
    assert len(s) == 2

    s.reconcile([L1], initial_due=lambda loc: 0.0)
    assert len(s) == 1
    got = s.pop_ready(now=1.0)
    assert got.key() == L1.key()
    assert s.pop_ready(now=1.0) is None  # removed L2 entry is skipped


def test_one_job_per_location_until_completion():
    s = scheduler.Schedule()
    s.reconcile([L1], initial_due=lambda loc: 0.0)

    loc = s.pop_ready(now=5.0)
    assert loc is not None
    # In-flight: not dispatchable again even though time has passed.
    assert s.pop_ready(now=5.0) is None

    s.complete(L1.key(), success=True, now=5.0, interval_seconds=10,
               backoff_seconds=1, max_attempts=3)
    assert s.pop_ready(now=5.0) is None        # rescheduled into the future
    assert s.next_due() >= 5.0 + 9             # ~ now + interval (minus jitter)


def test_failure_backoff_then_falls_back_to_interval():
    s = scheduler.Schedule()
    s.reconcile([L1], initial_due=lambda loc: 0.0)
    key = L1.key()

    now = 0.0
    assert s.pop_ready(now) is not None  # first dispatch
    # Each loop: complete a failure, then pop the rescheduled entry (so there is
    # always exactly one heap entry per location, as in real operation).
    for attempt in range(1, 5):
        s.complete(key, success=False, now=now, interval_seconds=100,
                   backoff_seconds=2, max_attempts=3)
        due = s.next_due()
        if attempt <= 3:                       # within max_attempts -> backoff
            assert due == now + 2.0
        else:                                  # exceeded -> full interval
            assert due >= now + 90
        now = due
        assert s.pop_ready(now) is not None


def test_behind_schedule_snaps_forward_no_catch_up():
    s = scheduler.Schedule()
    s.reconcile([L1], initial_due=lambda loc: 0.0)
    s.pop_ready(now=0.0)
    # Completing far in the future (we fell way behind): never schedule in the past.
    s.complete(L1.key(), success=True, now=1000.0, interval_seconds=10,
               backoff_seconds=1, max_attempts=3)
    assert s.next_due() >= 1000.0


# --------------------------------------------------------------------------- #
# Live run
# --------------------------------------------------------------------------- #


def test_run_scheduler_polls_each_location_and_cancels_cleanly(tmp_path):
    settings = Settings(
        locations=(L1, L2),
        poll_interval_minutes=60,
        db_path=str(tmp_path / "f.db"),
        event_dir=str(tmp_path / "events"),
    )
    db.init_db(settings.db_path)
    config = LiveConfig(settings, config_path=str(tmp_path / "missing.json"))
    writer = events.EventWriter(settings.event_dir, max_records=1, max_seconds=999)

    polled = []

    async def fake_fetch_one(location):
        polled.append(location.key())
        return HourlyForecast(
            source_type="nws_hourly_forecast", periods=[], generated_at="g",
            grid_ref="G", raw=b"{}",
        )

    async def run():
        task = asyncio.create_task(
            scheduler.run_scheduler(
                config, db.GridCache(settings.db_path), writer,
                fetch_one=fake_fetch_one, num_workers=2,
                interval_seconds=0.05, reconcile_seconds=999,
            )
        )
        try:
            async def both_polled():
                while {L1.key(), L2.key()} - set(polled):
                    await asyncio.sleep(0.005)
            await asyncio.wait_for(both_polled(), timeout=5)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(run())

    # Both locations were fetched, and their events were sealed to disk.
    assert {L1.key(), L2.key()} <= set(polled)
    assert events.iter_ready(settings.event_dir)
