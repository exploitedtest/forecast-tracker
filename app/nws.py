"""weather.gov API client, split into a cacheable gridpoint resolution and a
hot-path hourly fetch.

The two weather.gov calls have very different cadences: the ``/points`` ->
gridpoint mapping changes rarely (NWS recommends caching it), while the hourly
forecast changes every poll. Splitting them lets the scheduler resolve ``/points``
once per location per ``POINTS_REFRESH_HOURS`` and hit the cached hourly URL the
rest of the time -- halving request volume at 10k locations. A single
``httpx.AsyncClient`` is shared across all workers (passed in by the caller).
"""
import asyncio
import time
from dataclasses import dataclass
import logging

import httpx
from tenacity import (
    AsyncRetrying,
    before_sleep_log,
    retry_if_exception,
    stop_after_attempt,
    wait_random_exponential,
)

from .db import GridMapping

BASE_URL = "https://api.weather.gov"
SOURCE_TYPE = "nws_hourly_forecast"
NWS_RETRY_ATTEMPTS = 3
NWS_RETRY_MAX_WAIT_SECONDS = 30
# Statuses that mean the cached grid URL is stale (grid reassigned) rather than a
# transient error: re-resolve /points and retry once.
STALE_GRID_STATUSES = (404, 410)
log = logging.getLogger(__name__)


def build_headers(contact_email: str | None = None) -> dict[str, str]:
    """weather.gov requires a User-Agent identifying the application, ideally
    with contact info so NWS can reach out before blocking abusive traffic."""
    contact = f" ({contact_email})" if contact_email else ""
    return {
        "User-Agent": f"forecast-tracker{contact}",
        "Accept": "application/geo+json",
    }


@dataclass
class HourlyForecast:
    source_type: str
    periods: list[dict]
    generated_at: str | None   # provider's generation timestamp
    grid_ref: str | None       # e.g. 'TOP/32,81'
    raw: bytes                  # raw response body, verbatim


def _grid_ref_from_url(url: str) -> str | None:
    # e.g. https://api.weather.gov/gridpoints/TOP/32,81/forecast/hourly
    parts = url.split("/gridpoints/")
    if len(parts) != 2:
        return None
    return "/".join(parts[1].split("/")[:2])


def _is_retryable_http_error(exc: BaseException) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        status_code = exc.response.status_code
        return status_code == 429 or 500 <= status_code < 600
    return isinstance(exc, httpx.RequestError)


async def _retry_sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def _get_with_retries(client: httpx.AsyncClient, url: str) -> httpx.Response:
    async for attempt in AsyncRetrying(
        retry=retry_if_exception(_is_retryable_http_error),
        wait=wait_random_exponential(multiplier=1, max=NWS_RETRY_MAX_WAIT_SECONDS),
        stop=stop_after_attempt(NWS_RETRY_ATTEMPTS),
        reraise=True,
        sleep=_retry_sleep,
        before_sleep=before_sleep_log(log, logging.WARNING),
    ):
        with attempt:
            resp = await client.get(url)
            resp.raise_for_status()
            return resp

    raise RuntimeError("unreachable retry state")


class NWSClient:
    """The two weather.gov calls this service needs, as independent operations.

    Stateless apart from headers: coordinates are passed per call and the HTTP
    client is supplied by the caller, so one ``NWSClient`` + one shared
    ``httpx.AsyncClient`` serve all locations. Both calls retry transient
    transport errors, rate limits, and 5xx with randomized exponential backoff.
    """

    def __init__(self, contact_email: str | None = None):
        self.headers = build_headers(contact_email)

    async def resolve_points(
        self, client: httpx.AsyncClient, lat: float, lon: float
    ) -> tuple[str, str | None]:
        """Resolve coordinates to the hourly forecast URL + grid reference."""
        resp = await _get_with_retries(client, f"{BASE_URL}/points/{lat},{lon}")
        hourly_url = resp.json()["properties"]["forecastHourly"]
        return hourly_url, _grid_ref_from_url(hourly_url)

    async def fetch_hourly_url(
        self, client: httpx.AsyncClient, hourly_url: str
    ) -> HourlyForecast:
        """Fetch the hourly forecast from an already-resolved URL."""
        resp = await _get_with_retries(client, hourly_url)
        props = resp.json()["properties"]
        return HourlyForecast(
            source_type=SOURCE_TYPE,
            periods=props["periods"],
            generated_at=props.get("generatedAt") or props.get("updateTime"),
            grid_ref=_grid_ref_from_url(hourly_url),
            raw=resp.content,
        )


async def fetch_with_grid_cache(
    client: httpx.AsyncClient,
    nws: NWSClient,
    location,
    grid_cache,
    *,
    points_ttl_seconds: float,
    now_fn=time.time,
) -> HourlyForecast:
    """Fetch one location's hourly forecast using the grid cache.

    Resolves ``/points`` only when the cached mapping is missing or older than
    ``points_ttl_seconds``; on a stale-grid 404/410 from the cached URL it
    re-resolves once and retries. ``grid_cache`` is any object exposing
    ``get(key)``/``put(mapping)`` (see ``db.GridCache``).
    """
    key = location.key()
    mapping = grid_cache.get(key)
    if mapping is None or not mapping.is_fresh(points_ttl_seconds, now=now_fn()):
        mapping = await _resolve_and_cache(client, nws, location, grid_cache, now_fn)

    try:
        return await nws.fetch_hourly_url(client, mapping.hourly_url)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code not in STALE_GRID_STATUSES:
            raise
        log.info("Cached grid URL stale for %s (%s); re-resolving /points",
                 key, exc.response.status_code)
        mapping = await _resolve_and_cache(client, nws, location, grid_cache, now_fn)
        return await nws.fetch_hourly_url(client, mapping.hourly_url)


async def _resolve_and_cache(client, nws, location, grid_cache, now_fn) -> GridMapping:
    hourly_url, grid_ref = await nws.resolve_points(
        client, location.lat, location.lon
    )
    mapping = GridMapping(location.key(), hourly_url, grid_ref, now_fn())
    grid_cache.put(mapping)
    return mapping
