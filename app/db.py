"""SQLite persistence: a compact *summary projection*, not a per-poll fact store.

Raw observations live in the gzip-NDJSON event archive (``app/events.py``). SQL
holds only what the query needs, maintained incrementally so it grows with
*revisions and new hours*, not with polls:

- ``locations``            -- integer surrogate keys for high-cardinality joins
- ``poll_runs``            -- one row per fetch (incl. failures); idempotency ledger
- ``forecast_generations`` -- one row per distinct provider revision per location
- ``forecast_hour_samples``-- dedupe edge: which generations cover which hour
- ``forecast_hour_stats``  -- the answer to /forecasts/extremes (min/max + counts)

High-cardinality timestamps are stored as epoch-second INTEGERs; the API still
presents canonical ISO UTC. The projector is the only writer of the forecast
tables; the scheduler only touches ``location_grid_cache``.
"""
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .config import Location

SCHEMA_VERSION = 2

SCHEMA = """
CREATE TABLE IF NOT EXISTS locations (
    location_id INTEGER PRIMARY KEY,
    location_key TEXT NOT NULL UNIQUE,     -- 'lat,lon' at 4 decimals (Location.key())
    lat REAL NOT NULL,
    lon REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS poll_runs (
    run_id INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,         -- idempotency key from the event record
    location_id INTEGER NOT NULL REFERENCES locations(location_id),
    source_type TEXT NOT NULL,
    retrieved_at INTEGER NOT NULL,         -- epoch seconds UTC (our clock)
    forecast_generated_at INTEGER,         -- epoch seconds UTC (provider's), if exposed
    grid_ref TEXT,
    payload_hash TEXT,                     -- NULL for failures
    raw_payload_ref TEXT,                  -- '<chunk>#<event_id>' into the event archive
    status TEXT NOT NULL DEFAULT 'ok',     -- 'ok' | 'error' (failures are recorded too)
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_poll_runs_location_retrieved
    ON poll_runs (location_id, retrieved_at DESC);

CREATE TABLE IF NOT EXISTS forecast_generations (
    generation_id INTEGER PRIMARY KEY,
    location_id INTEGER NOT NULL REFERENCES locations(location_id),
    sample_key TEXT NOT NULL,              -- generation identity (gen-time or payload hash)
    forecast_generated_at INTEGER,
    payload_hash TEXT,
    first_run_id INTEGER NOT NULL REFERENCES poll_runs(run_id),
    UNIQUE (location_id, sample_key)
);

-- Dedupe edge: lets sample_count count distinct generations per hour without
-- storing per-hour temperatures. Clustered on the query key.
CREATE TABLE IF NOT EXISTS forecast_hour_samples (
    location_id INTEGER NOT NULL,
    target_hour INTEGER NOT NULL,          -- epoch seconds UTC (floored hour)
    generation_id INTEGER NOT NULL REFERENCES forecast_generations(generation_id),
    PRIMARY KEY (location_id, target_hour, generation_id)
) WITHOUT ROWID;

-- The /forecasts/extremes answer, maintained incrementally.
CREATE TABLE IF NOT EXISTS forecast_hour_stats (
    location_id INTEGER NOT NULL,
    target_hour INTEGER NOT NULL,          -- epoch seconds UTC (floored hour)
    unit TEXT NOT NULL,
    poll_count INTEGER NOT NULL,           -- snapshots covering this hour (every poll)
    sample_count INTEGER NOT NULL,         -- distinct provider revisions
    highest REAL NOT NULL,
    lowest REAL NOT NULL,
    PRIMARY KEY (location_id, target_hour, unit)
) WITHOUT ROWID;

-- Small operational state: cached weather.gov gridpoint mapping per location.
CREATE TABLE IF NOT EXISTS location_grid_cache (
    location_key TEXT PRIMARY KEY,
    hourly_url TEXT NOT NULL,
    grid_ref TEXT,
    resolved_at REAL NOT NULL
);
"""


class SchemaVersionError(RuntimeError):
    """Raised when an existing database is at an incompatible schema version."""


def _connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def _to_aware_utc(value: datetime | str) -> datetime:
    """Normalize an aware datetime / ISO string to UTC, seconds resolution.
    Rejects naive timestamps -- ambiguity is a bug, not a default."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        normalized = value.replace("Z", "+00:00") if value.endswith("Z") else value
        dt = datetime.fromisoformat(normalized)
    else:
        raise TypeError("timestamp must be an aware datetime or ISO string")

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")
    return dt.astimezone(timezone.utc).replace(microsecond=0)


def _to_epoch(value: datetime | str) -> int:
    """Aware datetime / ISO string -> epoch seconds (storage form)."""
    return int(_to_aware_utc(value).timestamp())


def _epoch_to_iso(epoch: int) -> str:
    """Epoch seconds -> canonical ISO UTC string (API/presentation form)."""
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def init_db(db_path: str) -> None:
    """Create the v2 schema on an empty database. Refuses to touch a non-empty
    database at a different schema version -- rebuild from the event archive
    (``python -m app.projector --rebuild``) or delete the file instead."""
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    with closing(_connect(db_path)) as conn, conn:
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        has_tables = conn.execute(
            "SELECT COUNT(*) FROM sqlite_master"
            " WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchone()[0]
        if has_tables and version != SCHEMA_VERSION:
            raise SchemaVersionError(
                f"{db_path} is schema v{version}, expected v{SCHEMA_VERSION}. "
                "Rebuild it with `python -m app.projector --rebuild` or delete it; "
                "the event archive is the durable history."
            )
        conn.executescript(SCHEMA)
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")


# --------------------------------------------------------------------------- #
# Projection: events -> summary tables (the projector's write path)
# --------------------------------------------------------------------------- #


@dataclass
class Observation:
    """One projected poll. ``forecast_rows`` are ``(target_hour, temperature,
    unit)`` tuples (empty for failures). Generation identity lives at the
    observation level -- one payload == one generation."""

    event_id: str
    source_type: str
    lat: float
    lon: float
    retrieved_at: datetime | str
    forecast_generated_at: datetime | str | None
    grid_ref: str | None
    payload_hash: str | None
    raw_payload_ref: str | None
    status: str
    error: str | None
    forecast_rows: list[tuple]


def _location_id(conn: sqlite3.Connection, lat: float, lon: float) -> int:
    key = Location(lat, lon).key()
    conn.execute(
        "INSERT OR IGNORE INTO locations (location_key, lat, lon) VALUES (?, ?, ?)",
        (key, lat, lon),
    )
    return conn.execute(
        "SELECT location_id FROM locations WHERE location_key = ?", (key,)
    ).fetchone()[0]


def project_observations(db_path: str, observations) -> tuple[int, int]:
    """Project a batch of observations in one transaction; return
    ``(inserted, skipped)``.

    ``poll_runs.event_id`` is UNIQUE and inserted *first*: a duplicate event
    skips every summary update, so re-projecting a chunk (e.g. after a crash
    before the file move) can't double-count. ``poll_count`` rises on every
    poll; ``sample_count`` rises only when a generation is newly seen for that
    hour; min/max update on every observation.
    """
    inserted = skipped = 0
    with closing(_connect(db_path)) as conn, conn:
        for obs in observations:
            location_id = _location_id(conn, obs.lat, obs.lon)
            gen_epoch = (
                _to_epoch(obs.forecast_generated_at)
                if obs.forecast_generated_at is not None
                else None
            )
            cursor = conn.execute(
                "INSERT OR IGNORE INTO poll_runs (event_id, location_id, source_type,"
                " retrieved_at, forecast_generated_at, grid_ref, payload_hash,"
                " raw_payload_ref, status, error)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    obs.event_id, location_id, obs.source_type,
                    _to_epoch(obs.retrieved_at), gen_epoch, obs.grid_ref,
                    obs.payload_hash, obs.raw_payload_ref, obs.status, obs.error,
                ),
            )
            if cursor.rowcount == 0:
                skipped += 1  # duplicate event_id: already projected
                continue
            inserted += 1
            if obs.status != "ok" or not obs.forecast_rows:
                continue

            generation_id = _generation_id(
                conn, location_id, gen_epoch, obs.payload_hash, cursor.lastrowid
            )
            for target_hour, temperature, unit in obs.forecast_rows:
                _apply_hour(conn, location_id, _to_epoch(target_hour),
                            generation_id, temperature, unit)
    return inserted, skipped


def _generation_id(conn, location_id, gen_epoch, payload_hash, run_id) -> int:
    # Same dedupe identity the old query's COALESCE(generated_at, hash) used,
    # namespaced so a hash can't collide with an epoch value.
    sample_key = f"gen:{gen_epoch}" if gen_epoch is not None else f"hash:{payload_hash}"
    conn.execute(
        "INSERT OR IGNORE INTO forecast_generations"
        " (location_id, sample_key, forecast_generated_at, payload_hash, first_run_id)"
        " VALUES (?, ?, ?, ?, ?)",
        (location_id, sample_key, gen_epoch, payload_hash, run_id),
    )
    return conn.execute(
        "SELECT generation_id FROM forecast_generations"
        " WHERE location_id = ? AND sample_key = ?",
        (location_id, sample_key),
    ).fetchone()[0]


def _apply_hour(conn, location_id, target_hour, generation_id, temperature, unit):
    edge = conn.execute(
        "INSERT OR IGNORE INTO forecast_hour_samples"
        " (location_id, target_hour, generation_id) VALUES (?, ?, ?)",
        (location_id, target_hour, generation_id),
    )
    newly = 1 if edge.rowcount else 0
    conn.execute(
        "INSERT INTO forecast_hour_stats"
        " (location_id, target_hour, unit, poll_count, sample_count, highest, lowest)"
        " VALUES (?, ?, ?, 1, ?, ?, ?)"
        " ON CONFLICT(location_id, target_hour, unit) DO UPDATE SET"
        "   poll_count = poll_count + 1,"
        "   sample_count = sample_count + ?,"
        "   highest = MAX(highest, excluded.highest),"
        "   lowest = MIN(lowest, excluded.lowest)",
        (location_id, target_hour, unit, newly, temperature, temperature, newly),
    )


# --------------------------------------------------------------------------- #
# Queries (stable signatures: callers pass lat/lon + ISO, unaware of the keys)
# --------------------------------------------------------------------------- #


def latest_retrieved_at(db_path: str, lat: float, lon: float) -> str | None:
    """Most recent retrieved_at for a location as canonical ISO UTC, or None.
    Reflects projected data, so it may lag the event stream -- the scheduler
    treats it as a best-effort resume hint."""
    key = Location(lat, lon).key()
    with closing(_connect(db_path)) as conn:
        row = conn.execute(
            "SELECT MAX(p.retrieved_at) FROM poll_runs p"
            " JOIN locations l ON l.location_id = p.location_id"
            " WHERE l.location_key = ?",
            (key,),
        ).fetchone()
    return _epoch_to_iso(row[0]) if row[0] is not None else None


def query_extremes(
    db_path: str, lat: float, lon: float, target_hour: datetime | str
) -> dict:
    """Min/max recorded forecast for a location and target hour, read straight
    from the summary. ``polls`` = snapshots covering the hour; ``samples`` =
    distinct provider revisions. Rows are aggregated across ``unit`` so the
    response stays single-valued (as the old ``MAX(unit)`` did)."""
    th = _to_epoch(target_hour)
    key = Location(lat, lon).key()
    with closing(_connect(db_path)) as conn:
        highest, lowest, polls, samples, unit = conn.execute(
            "SELECT MAX(s.highest), MIN(s.lowest),"
            " COALESCE(SUM(s.poll_count), 0), COALESCE(SUM(s.sample_count), 0),"
            " MAX(s.unit)"
            " FROM forecast_hour_stats s"
            " JOIN locations l ON l.location_id = s.location_id"
            " WHERE l.location_key = ? AND s.target_hour = ?",
            (key, th),
        ).fetchone()
    return {
        "highest": highest,
        "lowest": lowest,
        "polls": polls,
        "samples": samples,
        "unit": unit,
    }


# --------------------------------------------------------------------------- #
# Grid-mapping cache: read in-memory on the hot path, write-through on refresh
# --------------------------------------------------------------------------- #


@dataclass
class GridMapping:
    location_key: str
    hourly_url: str
    grid_ref: str | None
    resolved_at: float  # epoch seconds (wall clock), for TTL across restarts

    def is_fresh(self, ttl_seconds: float, *, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        return (now - self.resolved_at) < ttl_seconds


class GridCache:
    """In-memory cache of weather.gov gridpoint mappings, backed by SQLite.

    Reads are served from memory (every poll consults it); writes happen only
    when ``/points`` is resolved or refreshed, so the hot fetch path never
    touches SQL. ``load`` warms the cache from disk on startup."""

    def __init__(self, db_path: str):
        self._db_path = db_path
        self._mappings: dict[str, GridMapping] = {}

    def load(self) -> "GridCache":
        with closing(_connect(self._db_path)) as conn:
            for key, url, ref, resolved in conn.execute(
                "SELECT location_key, hourly_url, grid_ref, resolved_at"
                " FROM location_grid_cache"
            ):
                self._mappings[key] = GridMapping(key, url, ref, resolved)
        return self

    def get(self, location_key: str) -> GridMapping | None:
        return self._mappings.get(location_key)

    def put(self, mapping: GridMapping) -> None:
        self._mappings[mapping.location_key] = mapping
        with closing(_connect(self._db_path)) as conn, conn:
            conn.execute(
                "INSERT INTO location_grid_cache"
                " (location_key, hourly_url, grid_ref, resolved_at)"
                " VALUES (?, ?, ?, ?)"
                " ON CONFLICT(location_key) DO UPDATE SET"
                " hourly_url=excluded.hourly_url, grid_ref=excluded.grid_ref,"
                " resolved_at=excluded.resolved_at",
                (mapping.location_key, mapping.hourly_url, mapping.grid_ref,
                 mapping.resolved_at),
            )
