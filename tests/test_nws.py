"""weather.gov client: split resolve/fetch, retries, and grid-cache reuse."""
import asyncio

import httpx
import pytest

from app import nws
from app.config import Location


class FakeResponse:
    def __init__(self, payload=None, content=b"{}", status_code=200):
        self._payload = payload
        self.content = content
        self.status_code = status_code

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            req = httpx.Request("GET", "http://x")
            raise httpx.HTTPStatusError(
                "err", request=req, response=httpx.Response(self.status_code, request=req)
            )


class FakeClient:
    """A stand-in for the shared httpx.AsyncClient: records requested URLs and
    dispatches to a handler."""

    def __init__(self, handler):
        self._handler = handler
        self.requests = []

    async def get(self, url):
        self.requests.append(url)
        return self._handler(url)


class FakeGridCache:
    def __init__(self):
        self._m = {}

    def get(self, key):
        return self._m.get(key)

    def put(self, mapping):
        self._m[mapping.location_key] = mapping


POINTS_URL = f"{nws.BASE_URL}/points/39.7456,-97.0892"
HOURLY_URL = f"{nws.BASE_URL}/gridpoints/TOP/32,81/forecast/hourly"
NEW_HOURLY_URL = f"{nws.BASE_URL}/gridpoints/EAX/10,20/forecast/hourly"
LOCATION = Location(39.7456, -97.0892)


def _hourly_payload(temp=72, generated="gen"):
    return {"properties": {"periods": [{"temperature": temp}], "generatedAt": generated}}


async def _no_sleep(seconds):
    pass


def test_user_agent_includes_contact_email_when_configured():
    assert nws.build_headers("ops@example.com")["User-Agent"] == "forecast-tracker (ops@example.com)"
    assert nws.build_headers(None)["User-Agent"] == "forecast-tracker"

    client = nws.NWSClient(contact_email="ops@example.com")
    assert client.headers["User-Agent"] == "forecast-tracker (ops@example.com)"
    assert client.headers["Accept"] == "application/geo+json"


def test_resolve_points_and_fetch_hourly():
    def handler(url):
        if url == POINTS_URL:
            return FakeResponse({"properties": {"forecastHourly": HOURLY_URL}})
        if url == HOURLY_URL:
            return FakeResponse(_hourly_payload(generated="g1"), content=b"raw")
        raise AssertionError(url)

    client = FakeClient(handler)
    nwsc = nws.NWSClient()

    url, grid_ref = asyncio.run(nwsc.resolve_points(client, 39.7456, -97.0892))
    assert (url, grid_ref) == (HOURLY_URL, "TOP/32,81")

    forecast = asyncio.run(nwsc.fetch_hourly_url(client, HOURLY_URL))
    assert forecast.generated_at == "g1"
    assert forecast.grid_ref == "TOP/32,81"
    assert forecast.raw == b"raw"


def test_grid_cache_reuses_points_until_ttl_expires():
    clock = [1000.0]

    def handler(url):
        if url == POINTS_URL:
            return FakeResponse({"properties": {"forecastHourly": HOURLY_URL}})
        if url == HOURLY_URL:
            return FakeResponse(_hourly_payload(), content=b"raw")
        raise AssertionError(url)

    client = FakeClient(handler)
    nwsc = nws.NWSClient()
    cache = FakeGridCache()

    async def fetch():
        return await nws.fetch_with_grid_cache(
            client, nwsc, LOCATION, cache, points_ttl_seconds=100, now_fn=lambda: clock[0]
        )

    asyncio.run(fetch())
    asyncio.run(fetch())  # within TTL: must NOT hit /points again
    assert client.requests == [POINTS_URL, HOURLY_URL, HOURLY_URL]

    clock[0] = 1200.0  # past the 100s TTL
    asyncio.run(fetch())
    assert client.requests.count(POINTS_URL) == 2  # re-resolved


def test_stale_grid_404_triggers_one_reresolve():
    resolved = [HOURLY_URL, NEW_HOURLY_URL]

    def handler(url):
        if url == POINTS_URL:
            return FakeResponse({"properties": {"forecastHourly": resolved.pop(0)}})
        if url == HOURLY_URL:
            return FakeResponse(status_code=404)  # cached grid went stale
        if url == NEW_HOURLY_URL:
            return FakeResponse(_hourly_payload(generated="fresh"), content=b"raw")
        raise AssertionError(url)

    client = FakeClient(handler)
    forecast = asyncio.run(
        nws.fetch_with_grid_cache(
            client, nws.NWSClient(), LOCATION, FakeGridCache(),
            points_ttl_seconds=100, now_fn=lambda: 1000.0,
        )
    )
    assert forecast.grid_ref == "EAX/10,20"
    assert client.requests == [POINTS_URL, HOURLY_URL, POINTS_URL, NEW_HOURLY_URL]


def test_get_with_retries_retries_transient_errors(monkeypatch):
    monkeypatch.setattr(nws, "_retry_sleep", _no_sleep)
    attempts = []

    def handler(url):
        attempts.append(url)
        if len(attempts) == 1:
            raise httpx.ConnectError("wobble")
        if len(attempts) == 2:
            return FakeResponse(status_code=503)
        return FakeResponse({"properties": {"forecastHourly": HOURLY_URL}})

    client = FakeClient(handler)
    url, _ = asyncio.run(nws.NWSClient().resolve_points(client, 39.7456, -97.0892))
    assert url == HOURLY_URL
    assert len(attempts) == 3
