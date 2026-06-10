"""SQLite persistence for poll runs and extracted hourly forecasts."""
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS poll_runs (
    run_id INTEGER PRIMARY KEY,
    source_type TEXT NOT NULL,            -- e.g. 'nws_hourly_forecast'
    lat REAL NOT NULL,
    lon REAL NOT NULL,
    retrieved_at TEXT NOT NULL,           -- when we pulled this snapshot (ISO 8601, UTC)
    forecast_generated_at TEXT,           -- provider's generation timestamp, if exposed
    grid_ref TEXT,                        -- provider grid cell (e.g. 'TOP/32,81')
    payload_hash TEXT NOT NULL,           -- sha256 of the raw response body
    raw_payload BLOB NOT NULL             -- gzip-compressed raw response body
);

CREATE TABLE IF NOT EXISTS forecasts (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES poll_runs(run_id),
    lat REAL NOT NULL,
    lon REAL NOT NULL,
    target_hour TEXT NOT NULL,            -- UTC bucket hour the row is filed under (ISO 8601)
    period_start TEXT NOT NULL,           -- provider's exact period start (ISO 8601, UTC)
                                          -- May differ from target_hour for partial first periods.
    lead_time_hours REAL NOT NULL,        -- period_start minus forecast generation time
    temperature REAL NOT NULL,
    unit TEXT NOT NULL
);

-- Intentionally non-unique: snapshots accumulate one row per poll per hour.
CREATE INDEX IF NOT EXISTS idx_forecasts_lookup
    ON forecasts (lat, lon, target_hour);
"""


def _connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def _canonical_utc_iso(value: datetime | str) -> str:
    """Normalize aware datetimes/ISO timestamps to canonical UTC seconds."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        normalized = value.replace("Z", "+00:00") if value.endswith("Z") else value
        dt = datetime.fromisoformat(normalized)
    else:
        raise TypeError("timestamp must be an aware datetime or ISO string")

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")

    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat()


def init_db(db_path: str) -> None:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    with closing(_connect(db_path)) as conn, conn:
        conn.executescript(SCHEMA)


def insert_poll_run(
    db_path: str,
    *,
    source_type: str,
    lat: float,
    lon: float,
    retrieved_at: datetime | str,
    forecast_generated_at: datetime | str | None,
    grid_ref: str | None,
    payload_hash: str,
    raw_payload: bytes,
) -> int:
    retrieved_at_utc = _canonical_utc_iso(retrieved_at)
    forecast_generated_at_utc = (
        _canonical_utc_iso(forecast_generated_at)
        if forecast_generated_at is not None
        else None
    )

    with closing(_connect(db_path)) as conn, conn:
        cursor = conn.execute(
            "INSERT INTO poll_runs (source_type, lat, lon, retrieved_at,"
            " forecast_generated_at, grid_ref, payload_hash, raw_payload)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                source_type,
                lat,
                lon,
                retrieved_at_utc,
                forecast_generated_at_utc,
                grid_ref,
                payload_hash,
                raw_payload,
            ),
        )
        return cursor.lastrowid


def latest_retrieved_at(db_path: str, lat: float, lon: float) -> str | None:
    """Most recent retrieved_at (our clock, not the provider's) for a
    location, or None if it has never been polled."""
    with closing(_connect(db_path)) as conn:
        row = conn.execute(
            "SELECT MAX(retrieved_at) FROM poll_runs WHERE lat = ? AND lon = ?",
            (lat, lon),
        ).fetchone()
    return row[0]


def insert_forecasts(db_path: str, rows: list[tuple]) -> None:
    """Insert (run_id, lat, lon, target_hour, period_start, lead_time_hours,
    temperature, unit) rows."""
    normalized_rows = [
        (
            run_id,
            lat,
            lon,
            _canonical_utc_iso(target_hour),
            _canonical_utc_iso(period_start),
            lead_time_hours,
            temperature,
            unit,
        )
        for run_id, lat, lon, target_hour, period_start, lead_time_hours,
        temperature, unit in rows
    ]
    with closing(_connect(db_path)) as conn, conn:
        conn.executemany(
            "INSERT INTO forecasts (run_id, lat, lon, target_hour, period_start,"
            " lead_time_hours, temperature, unit)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            normalized_rows,
        )


def query_extremes(
    db_path: str, lat: float, lon: float, target_hour: datetime | str
) -> dict:
    """Min/max recorded forecast for a location and target hour.

    Min/max are computed over every stored snapshot; repeated polls of an
    unchanged forecast carry identical temperatures, so they can't skew the
    extremes. We report both counts: 'polls' (snapshots stored) and 'samples'
    (distinct provider forecast generations, i.e. actual revisions observed),
    using the payload hash as the dedupe key for sources that don't expose a
    generation timestamp.
    """
    target_hour_utc = _canonical_utc_iso(target_hour)
    with closing(_connect(db_path)) as conn:
        highest, lowest, polls, samples, unit = conn.execute(
            """
            SELECT
                MAX(f.temperature),
                MIN(f.temperature),
                COUNT(*),
                COUNT(DISTINCT COALESCE(r.forecast_generated_at, r.payload_hash)),
                MAX(f.unit)
            FROM forecasts f
            JOIN poll_runs r ON r.run_id = f.run_id
            WHERE f.lat = ? AND f.lon = ? AND f.target_hour = ?
            """,
            (lat, lon, target_hour_utc),
        ).fetchone()
    return {
        "highest": highest,
        "lowest": lowest,
        "polls": polls,
        "samples": samples,
        "unit": unit,
    }
