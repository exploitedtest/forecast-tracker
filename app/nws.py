import asyncio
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

BASE_URL = "https://api.weather.gov"
SOURCE_TYPE = "nws_hourly_forecast"
NWS_RETRY_ATTEMPTS = 3
NWS_RETRY_MAX_WAIT_SECONDS = 30
log = logging.getLogger(__name__)

# weather.gov requires a User-Agent identifying the application, ideally with
# contact info so NWS can reach out before blocking abusive traffic.
def build_headers(contact_email: str | None = None) -> dict[str, str]:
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


async def _resolve_hourly_url(client: httpx.AsyncClient, lat: float, lon: float) -> str:
    resp = await _get_with_retries(client, f"{BASE_URL}/points/{lat},{lon}")
    return resp.json()["properties"]["forecastHourly"]


class NWSClient:
    """Thin wrapper around the two weather.gov calls this service needs.

    The /points/{lat},{lon} lookup maps coordinates to a gridpoint. It is
    checked before every hourly forecast fetch so NWS grid reassignments are
    picked up even if the previous hourly URL still works. Both NWS calls retry
    transient transport errors, rate limits, and server errors with randomized
    exponential backoff. The grid reference is recorded per poll run so a grid
    reassignment is visible in the data rather than silent.
    """

    def __init__(self, lat: float, lon: float, contact_email: str | None = None):
        self.lat = lat
        self.lon = lon
        self.headers = build_headers(contact_email)

    async def fetch_hourly(self) -> HourlyForecast:
        # The client is deliberately per-poll: polls are spaced far enough
        # apart that any keep-alive connection would expire between them, so
        # a long-lived client buys nothing. The two requests within a poll
        # (points resolution + hourly fetch) already share this client's
        # connection pool.
        async with httpx.AsyncClient(headers=self.headers, timeout=30) as client:
            hourly_url = await _resolve_hourly_url(client, self.lat, self.lon)

            resp = await _get_with_retries(client, hourly_url)

            props = resp.json()["properties"]
            return HourlyForecast(
                source_type=SOURCE_TYPE,
                periods=props["periods"],
                generated_at=props.get("generatedAt") or props.get("updateTime"),
                grid_ref=_grid_ref_from_url(hourly_url),
                raw=resp.content,
            )
