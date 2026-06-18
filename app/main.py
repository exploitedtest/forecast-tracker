"""FastAPI app: query API plus the background scheduler's lifecycle."""
import asyncio
import logging
from contextlib import asynccontextmanager, suppress
from datetime import date, datetime, timezone

from fastapi import FastAPI, HTTPException, Query

from . import db, events, scheduler
from .config import LiveConfig, Location, bootstrap_settings, normalize_coord

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # bootstrap_settings never raises: an invalid config logs a warning and
    # boots with no locations rather than crashing the server. The scheduler's
    # reload loop picks the config up once the file is valid.
    settings = bootstrap_settings()
    db.init_db(settings.db_path)
    config = LiveConfig(settings)
    app.state.config = config

    grid_cache = db.GridCache(settings.db_path).load()
    event_writer = events.EventWriter(
        settings.event_dir,
        max_records=settings.event_chunk_max_records,
        max_seconds=settings.event_chunk_max_seconds,
    )
    poll_task = asyncio.create_task(
        scheduler.run_scheduler(config, grid_cache, event_writer)
    )
    try:
        yield
    finally:
        poll_task.cancel()
        with suppress(asyncio.CancelledError):
            await poll_task


app = FastAPI(title="Forecast Tracker", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/forecasts/extremes")
async def forecast_extremes(
    lat: str,
    lon: str,
    day: date = Query(alias="date", description="UTC date, YYYY-MM-DD"),
    hour: int = Query(ge=0, le=23, description="UTC hour of day"),
):
    """Return the highest and lowest recorded forecast temperature for the
    given location at the given UTC date and hour, across all snapshots
    recorded so far."""
    settings = app.state.config.settings

    try:
        req = Location(normalize_coord(lat), normalize_coord(lon))
    except ValueError:
        raise HTTPException(status_code=400, detail="lat and lon must be numeric")

    if not settings.locations:
        raise HTTPException(
            status_code=503,
            detail="No locations are configured yet; check the server config",
        )
    if req not in set(settings.locations):
        # Don't enumerate the tracked set -- it can be 10k locations long.
        raise HTTPException(
            status_code=400,
            detail=(
                f"This service does not track ({req.lat}, {req.lon}); "
                f"{len(settings.locations)} location(s) are tracked"
            ),
        )

    target_hour = datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc).isoformat()
    result = db.query_extremes(settings.db_path, req.lat, req.lon, target_hour)

    if result["samples"] == 0:
        raise HTTPException(
            status_code=404,
            detail="No recorded forecasts for that date and hour",
        )

    return {
        "location": {"lat": req.lat, "lon": req.lon},
        "target_hour_utc": target_hour,
        "highest": result["highest"],
        "lowest": result["lowest"],
        "unit": result["unit"],
        "samples": result["samples"],
        "polls": result["polls"],
    }
