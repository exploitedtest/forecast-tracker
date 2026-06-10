"""FastAPI app: query API plus the background poller's lifecycle."""
import asyncio
import logging
from contextlib import asynccontextmanager, suppress
from datetime import date, datetime, timezone

from fastapi import FastAPI, HTTPException, Query

from . import db, poller
from .config import load_settings, normalize_coord

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    db.init_db(settings.db_path)
    app.state.settings = settings

    poll_task = asyncio.create_task(poller.poll_forever(settings))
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
    settings = app.state.settings

    try:
        req_lat = normalize_coord(lat)
        req_lon = normalize_coord(lon)
    except ValueError:
        raise HTTPException(status_code=400, detail="lat and lon must be numeric")

    if (req_lat, req_lon) != (settings.lat, settings.lon):
        raise HTTPException(
            status_code=400,
            detail=f"This service only tracks location ({settings.lat}, {settings.lon})",
        )

    target_hour = datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc).isoformat()
    result = db.query_extremes(settings.db_path, req_lat, req_lon, target_hour)

    if result["samples"] == 0:
        raise HTTPException(
            status_code=404,
            detail="No recorded forecasts for that date and hour",
        )

    return {
        "location": {"lat": req_lat, "lon": req_lon},
        "target_hour_utc": target_hour,
        "highest": result["highest"],
        "lowest": result["lowest"],
        "unit": result["unit"],
        "samples": result["samples"],
        "polls": result["polls"],
    }
