"""Pure helpers for turning a raw weather.gov hourly payload into forecast rows.

Kept free of I/O so both a fetch path and the projector can reuse them. The
projector is the current caller: it parses the archived raw payload and extracts
the rows that get written to SQL.
"""
import json
from datetime import datetime, timezone


def parse_utc(timestamp: str) -> datetime:
    """Parse an ISO 8601 timestamp (any offset) into an aware UTC datetime."""
    return datetime.fromisoformat(timestamp).astimezone(timezone.utc)


def floor_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def lead_time_hours(target: datetime, generated: datetime) -> float:
    """Forecast horizon: how far ahead of generation time the target hour is."""
    return round((target - generated).total_seconds() / 3600, 2)


def extract_rows(
    raw: bytes,
    *,
    generated_at: str | None,
    retrieved_at: datetime,
    forecast_hours: int,
) -> list[tuple]:
    """Extract ``(target_hour, period_start, lead_time_hours, temperature, unit)``
    rows from a raw NWS hourly payload.

    Lead time is computed against the provider's generation timestamp, falling
    back to our retrieval time when the source doesn't expose one (same rule the
    original poller used).
    """
    props = json.loads(raw)["properties"]
    periods = props["periods"]
    generated = parse_utc(generated_at) if generated_at else retrieved_at

    rows = []
    for period in periods[:forecast_hours]:
        start = parse_utc(period["startTime"])
        target = floor_hour(start)
        rows.append(
            (
                target.isoformat(),
                start.isoformat(),
                lead_time_hours(start, generated),
                float(period["temperature"]),
                period["temperatureUnit"],
            )
        )
    return rows
