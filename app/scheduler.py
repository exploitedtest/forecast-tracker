"""Time-spread poll scheduler + bounded fetch workers.

Replaces the old burst-then-sleep ``poll_all`` loop. Instead of fetching every
location at the top of the interval, each location is given a stable phase across
the interval (hash of its key), so ~10k locations produce a steady trickle of
requests rather than a once-an-hour stampede.

Concurrency model: the scheduler task is the **sole owner** of the heap. Workers
never touch it -- they pull a location off a queue, fetch it, append an event,
and report the outcome back on a completion queue; the scheduler does all
rescheduling. No locks, no torn heap state at scale.

Freshness is **best-effort**: at most one in-flight job per location, and a
location that has fallen behind is snapped forward to the next interval rather
than queuing catch-up polls for every missed slot.
"""
import asyncio
import hashlib
import heapq
import logging
import random
import time
import uuid
from datetime import datetime, timezone

import httpx

from . import db, events
from .config import LiveConfig, Location, Settings
from .forecast import parse_utc
from .nws import SOURCE_TYPE, NWSClient, fetch_with_grid_cache
from .ratelimit import TokenBucket

log = logging.getLogger(__name__)
JITTER_RATIO = 0.10


def hash_phase_seconds(location_key: str, interval_seconds: float) -> float:
    """Deterministic offset in ``[0, interval)`` for a location.

    Hashing the key spreads locations across the interval and is *stable*: adding
    or removing locations doesn't reshuffle everyone else's slot, so reloads and
    restarts don't trigger a re-stampede.
    """
    digest = hashlib.sha256(location_key.encode()).digest()
    frac = int.from_bytes(digest[:8], "big") / 2**64
    return frac * interval_seconds


def _jittered(interval_seconds: float) -> float:
    jitter = interval_seconds * JITTER_RATIO
    return max(0.0, interval_seconds + random.uniform(-jitter, jitter))


class Schedule:
    """Min-heap of ``(due, seq, location_key)`` plus the bookkeeping that keeps
    exactly one in-flight job per location. Pure and synchronous: the async loop
    owns one instance and is the only caller.
    """

    def __init__(self):
        self._heap: list[tuple[float, int, str]] = []
        self._seq = 0
        self._locations: dict[str, Location] = {}   # currently-tracked
        self._scheduled: set[str] = set()           # have a live heap entry
        self.inflight: set[str] = set()             # dispatched, awaiting completion
        self._failures: dict[str, int] = {}
        self.max_overdue_seconds = 0.0

    def __len__(self) -> int:
        return len(self._locations)

    def _push(self, key: str, due: float) -> None:
        heapq.heappush(self._heap, (due, self._seq, key))
        self._seq += 1
        self._scheduled.add(key)

    def reconcile(self, locations, *, initial_due) -> None:
        """Bring the tracked set in line with config: add new locations (slotted
        at ``initial_due(location)``), drop removed ones (lazily -- a stale heap
        entry is skipped when popped)."""
        desired = {loc.key(): loc for loc in locations}
        for key in list(self._locations):
            if key not in desired:
                del self._locations[key]
                self._failures.pop(key, None)
        for key, loc in desired.items():
            if key not in self._locations:
                self._locations[key] = loc
                if key not in self.inflight and key not in self._scheduled:
                    self._push(key, initial_due(loc))
            else:
                self._locations[key] = loc

    def next_due(self) -> float | None:
        for due, _seq, key in self._heap:
            if key in self._locations and key not in self.inflight:
                return due
        return None

    def pop_ready(self, now: float):
        """Pop and return the next dispatchable ``Location`` whose due time has
        passed, marking it in-flight; or None if nothing is ready."""
        while self._heap and self._heap[0][0] <= now:
            due, _seq, key = heapq.heappop(self._heap)
            self._scheduled.discard(key)
            if key not in self._locations or key in self.inflight:
                continue  # removed, or already in-flight (stale duplicate entry)
            self.inflight.add(key)
            overdue = now - due
            if overdue > self.max_overdue_seconds:
                self.max_overdue_seconds = overdue
            return self._locations[key]
        return None

    def complete(
        self,
        key: str,
        *,
        success: bool,
        now: float,
        interval_seconds: float,
        backoff_seconds: float,
        max_attempts: int,
    ) -> None:
        """Reschedule a finished location. Success → next interval (jittered).
        Failure → short backoff, up to ``max_attempts`` consecutive times, then
        fall back to the interval. Never schedules in the past (skip catch-up)."""
        self.inflight.discard(key)
        if key not in self._locations:
            return  # removed while in flight
        if success:
            self._failures[key] = 0
            due = now + _jittered(interval_seconds)
        else:
            attempts = self._failures.get(key, 0) + 1
            self._failures[key] = attempts
            if attempts <= max_attempts:
                due = now + backoff_seconds
            else:
                self._failures[key] = 0
                due = now + _jittered(interval_seconds)
        self._push(key, max(due, now))


async def _worker(
    name: str,
    work_queue: "asyncio.Queue[Location]",
    completion_queue: "asyncio.Queue[tuple[str, bool]]",
    fetch_one,
    event_writer: events.EventWriter,
    source_type: str,
) -> None:
    """Pull locations, fetch, append an event (success or failure), report back.

    Every poll becomes an event -- failures included, with error metadata -- so
    the projector can build a failure ledger. A worker never mutates the
    schedule; it only reports outcomes."""
    while True:
        location = await work_queue.get()
        event_id = uuid.uuid4().hex
        retrieved_at = datetime.now(timezone.utc).isoformat()
        try:
            forecast = await fetch_one(location)
            record = events.observation_record(
                event_id=event_id,
                location_key=location.key(),
                lat=location.lat,
                lon=location.lon,
                source_type=forecast.source_type,
                retrieved_at=retrieved_at,
                forecast_generated_at=forecast.generated_at,
                grid_ref=forecast.grid_ref,
                payload_hash=hashlib.sha256(forecast.raw).hexdigest(),
                raw=forecast.raw,
                status="ok",
                error=None,
            )
            success = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 -- one bad location must not kill the worker
            log.warning("Poll failed for %s: %s", location.key(), exc)
            record = events.observation_record(
                event_id=event_id,
                location_key=location.key(),
                lat=location.lat,
                lon=location.lon,
                source_type=source_type,
                retrieved_at=retrieved_at,
                forecast_generated_at=None,
                grid_ref=None,
                payload_hash=None,
                raw=None,
                status="error",
                error=f"{type(exc).__name__}: {exc}",
            )
            success = False
        await event_writer.append(record)
        await completion_queue.put((location.key(), success))
        work_queue.task_done()


def _make_initial_due(db_path: str, interval_seconds: float, now_mono: float):
    """Initial due time for a location: resume from its own last poll if we have
    history (best-effort, from projected data), else stagger by hash phase."""
    def initial_due(location: Location) -> float:
        last = db.latest_retrieved_at(db_path, location.lat, location.lon)
        if last:
            elapsed = (datetime.now(timezone.utc) - parse_utc(last)).total_seconds()
            remaining = min(max(interval_seconds - elapsed, 0.0), interval_seconds)
            return now_mono + remaining
        return now_mono + hash_phase_seconds(location.key(), interval_seconds)
    return initial_due


async def run_scheduler(
    config: LiveConfig,
    grid_cache: db.GridCache,
    event_writer: events.EventWriter,
    *,
    fetch_one=None,
    nws: NWSClient | None = None,
    client: httpx.AsyncClient | None = None,
    num_workers: int | None = None,
    interval_seconds: float | None = None,
    points_ttl_seconds: float | None = None,
    failure_backoff_seconds: float = 60.0,
    failure_max_attempts: int = 5,
    reconcile_seconds: float = 30.0,
    lag_warn_seconds: float = 0.0,
    time_fn=time.monotonic,
) -> None:
    """Run the scheduler until cancelled.

    ``fetch_one(location) -> HourlyForecast`` is injectable for tests; by default
    it acquires a rate-limit token and fetches via the shared httpx client +
    grid cache.
    """
    settings: Settings = config.settings
    nws = nws or NWSClient(settings.user_agent_email)
    num_workers = num_workers or max(1, settings.max_outstanding_nws_requests)
    interval_seconds = (
        interval_seconds
        if interval_seconds is not None
        else settings.poll_interval_minutes * 60
    )
    points_ttl_seconds = (
        points_ttl_seconds
        if points_ttl_seconds is not None
        else settings.points_refresh_hours * 3600
    )

    owns_client = client is None
    if fetch_one is None:
        client = client or httpx.AsyncClient(headers=nws.headers, timeout=30)
        limiter = TokenBucket(settings.nws_requests_per_second)

        async def fetch_one(location: Location):
            # One token per location poll. /points is cached, so the rare second
            # request on a refresh is an accepted slight under-count.
            await limiter.acquire()
            return await fetch_with_grid_cache(
                client, nws, location, grid_cache,
                points_ttl_seconds=points_ttl_seconds,
            )

    schedule = Schedule()
    work_queue: asyncio.Queue[Location] = asyncio.Queue()
    completion_queue: asyncio.Queue[tuple[str, bool]] = asyncio.Queue()

    now = time_fn()
    schedule.reconcile(
        config.settings.locations,
        initial_due=_make_initial_due(settings.db_path, interval_seconds, now),
    )
    last_reconcile = now

    workers = [
        asyncio.create_task(
            _worker(f"w{i}", work_queue, completion_queue, fetch_one,
                    event_writer, SOURCE_TYPE)
        )
        for i in range(num_workers)
    ]
    try:
        while True:
            # 1) Process any completed polls (reschedule them).
            while not completion_queue.empty():
                key, success = completion_queue.get_nowait()
                schedule.complete(
                    key, success=success, now=time_fn(),
                    interval_seconds=interval_seconds,
                    backoff_seconds=failure_backoff_seconds,
                    max_attempts=failure_max_attempts,
                )

            # 2) Periodically reload config + reconcile, and roll aged chunks.
            now = time_fn()
            if now - last_reconcile >= reconcile_seconds:
                config.refresh()
                schedule.reconcile(
                    config.settings.locations,
                    initial_due=_make_initial_due(
                        settings.db_path, interval_seconds, now
                    ),
                )
                last_reconcile = now
                await event_writer.maybe_roll()
                if schedule.max_overdue_seconds > lag_warn_seconds:
                    log.info(
                        "Scheduler lag: most-overdue poll was %.1fs late (%d tracked)",
                        schedule.max_overdue_seconds, len(schedule),
                    )
                    schedule.max_overdue_seconds = 0.0

            # 3) Dispatch everything currently due.
            now = time_fn()
            while (location := schedule.pop_ready(now)) is not None:
                await work_queue.put(location)

            # 4) Sleep until the next due time or the next reconcile, waking early
            #    if a completion arrives so it can be rescheduled promptly.
            next_due = schedule.next_due()
            wake_at = min(
                next_due if next_due is not None else now + reconcile_seconds,
                last_reconcile + reconcile_seconds,
            )
            delay = wake_at - time_fn()
            if delay > 0:
                try:
                    key, success = await asyncio.wait_for(
                        completion_queue.get(), timeout=delay
                    )
                    schedule.complete(
                        key, success=success, now=time_fn(),
                        interval_seconds=interval_seconds,
                        backoff_seconds=failure_backoff_seconds,
                        max_attempts=failure_max_attempts,
                    )
                except asyncio.TimeoutError:
                    pass
    finally:
        for w in workers:
            w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        await event_writer.aclose()
        if owns_client and client is not None:
            await client.aclose()
