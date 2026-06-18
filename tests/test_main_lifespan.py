"""Verify lifespan shutdown cancels AND awaits the poll task."""
import asyncio

import pytest
from fastapi import FastAPI

from app import main
from app.config import Location, Settings


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
async def test_lifespan_awaits_cancelled_poll_task_on_exception(monkeypatch, tmp_path):
    settings = Settings(
        locations=(Location(39.7456, -97.0892),),
        poll_interval_minutes=60,
        db_path=str(tmp_path / "test.db"),
    )
    monkeypatch.setattr(main, "bootstrap_settings", lambda: settings)
    monkeypatch.setattr(main.db, "init_db", lambda db_path: None)
    # Don't touch disk for the grid cache / event store in this lifecycle test.
    monkeypatch.setattr(main.db.GridCache, "load", lambda self: self)
    monkeypatch.setattr(main.events, "EventWriter", lambda *a, **k: object())

    started = asyncio.Event()
    cleaned_up = asyncio.Event()

    async def fake_run_scheduler(config, grid_cache, event_writer):
        started.set()
        try:
            await asyncio.Event().wait()  # block until cancelled
        finally:
            # cancel() alone only *requests* cancellation; this finally runs
            # when the event loop delivers it, which happens before lifespan
            # exits only if lifespan awaits the cancelled task. (No await
            # here: a pending cancellation re-raises at the next await.)
            cleaned_up.set()

    monkeypatch.setattr(main.scheduler, "run_scheduler", fake_run_scheduler)

    class AppExploded(Exception):
        pass

    # Exception exit proves the try/finally cleanup path runs and the
    # original exception is preserved.
    with pytest.raises(AppExploded):
        async with main.lifespan(FastAPI()):
            # Let the event loop actually start the poll task; a task
            # cancelled before its first run never enters its try block.
            await started.wait()
            raise AppExploded()

    assert cleaned_up.is_set()
