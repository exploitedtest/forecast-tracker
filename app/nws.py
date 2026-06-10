from dataclasses import dataclass

import httpx

BASE_URL = "https://api.weather.gov"
SOURCE_TYPE = "nws_hourly_forecast"

# weather.gov requires a User-Agent identifying the application.
HEADERS = {
    "User-Agent": "forecast-tracker (senior SWE take-home exercise)",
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


class NWSClient:
    """Thin wrapper around the two weather.gov calls this service needs.

    The /points/{lat},{lon} lookup maps coordinates to a gridpoint and only
    needs to happen once, so the resulting hourly forecast URL is cached. If
    a cached URL ever fails (grid metadata can change), it is re-resolved on
    the next poll. The grid reference is recorded per poll run so a grid
    reassignment is visible in the data rather than silent.
    """

    def __init__(self, lat: float, lon: float):
        self.lat = lat
        self.lon = lon
        self._hourly_url: str | None = None

    async def fetch_hourly(self) -> HourlyForecast:
        async with httpx.AsyncClient(headers=HEADERS, timeout=30) as client:
            if self._hourly_url is None:
                resp = await client.get(f"{BASE_URL}/points/{self.lat},{self.lon}")
                resp.raise_for_status()
                self._hourly_url = resp.json()["properties"]["forecastHourly"]

            resp = await client.get(self._hourly_url)
            if resp.is_error:
                self._hourly_url = None
                resp.raise_for_status()

            props = resp.json()["properties"]
            return HourlyForecast(
                source_type=SOURCE_TYPE,
                periods=props["periods"],
                generated_at=props.get("generatedAt") or props.get("updateTime"),
                grid_ref=_grid_ref_from_url(self._hourly_url),
                raw=resp.content,
            )
