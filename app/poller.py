import asyncio
import gzip
import hashlib
import logging
import random
from datetime import datetime, timedelta, timezone

from . import db
from .config import Settings
from .nws import NWSClient

log = logging.getLogger(__name__)
POLL_INTERVAL_JITTER_RATIO = 0.10


def parse_utc(timestamp: str) -> datetime:
    """Parse an ISO 8601 timestamp (any offset) into an aware UTC datetime."""
    return datetime.fromisoformat(timestamp).astimezone(timezone.utc)


def floor_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def lead_time_hours(target: datetime, generated: datetime) -> float:
    """Forecast horizon: how far ahead of generation time the target hour is."""
    return round((target - generated).total_seconds() / 3600, 2)


def jittered_interval_seconds(interval_seconds: int) -> float:
    if interval_seconds <= 0:
        return 0.0

    jitter = interval_seconds * POLL_INTERVAL_JITTER_RATIO
    return max(1.0, interval_seconds + random.uniform(-jitter, jitter))


async def poll_once(settings: Settings, client: NWSClient) -> int:
    forecast = await client.fetch_hourly()
    retrieved_at = datetime.now(timezone.utc)

    run_id = db.insert_poll_run(
        settings.db_path,
        source_type=forecast.source_type,
        lat=settings.lat,
        lon=settings.lon,
        retrieved_at=retrieved_at.isoformat(),
        forecast_generated_at=forecast.generated_at,
        grid_ref=forecast.grid_ref,
        payload_hash=hashlib.sha256(forecast.raw).hexdigest(),
        raw_payload=gzip.compress(forecast.raw),
    )

    # Lead time is computed against the provider's generation timestamp,
    # falling back to our retrieval time if the source doesn't expose one.
    generated = (
        parse_utc(forecast.generated_at) if forecast.generated_at else retrieved_at
    )
    rows = []
    for period in forecast.periods[: settings.forecast_hours]:
        target = floor_hour(parse_utc(period["startTime"]))
        rows.append(
            (
                run_id,
                settings.lat,
                settings.lon,
                target.isoformat(),
                lead_time_hours(target, generated),
                float(period["temperature"]),
                period["temperatureUnit"],
            )
        )
    db.insert_forecasts(settings.db_path, rows)

    if settings.retention_days > 0:
        cutoff = retrieved_at - timedelta(days=settings.retention_days)
        pruned = db.prune_older_than(settings.db_path, cutoff.isoformat())
        if pruned:
            log.info("Pruned %d poll runs older than %d days", pruned, settings.retention_days)

    return len(rows)


async def poll_forever(settings: Settings) -> None:
    client = NWSClient(settings.lat, settings.lon)
    interval_seconds = settings.poll_interval_minutes * 60

    while True:
        try:
            count = await poll_once(settings, client)
            log.info(
                "Stored %d hourly forecasts for (%s, %s)",
                count, settings.lat, settings.lon,
            )
        except Exception:
            log.exception("Forecast poll failed; will retry next interval")
        await asyncio.sleep(jittered_interval_seconds(interval_seconds))
