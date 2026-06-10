import asyncio

import httpx

from app import nws


class FakeResponse:
    def __init__(self, payload, content=b"{}", is_error=False):
        self._payload = payload
        self.content = content
        self.is_error = is_error

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.is_error:
            raise AssertionError("unexpected HTTP error in fake response")


async def _no_sleep(seconds):
    pass


def test_user_agent_includes_contact_email_when_configured():
    headers = nws.build_headers("ops@example.com")
    assert headers["User-Agent"] == "forecast-tracker (ops@example.com)"

    headers = nws.build_headers(None)
    assert headers["User-Agent"] == "forecast-tracker"

    client = nws.NWSClient(39.7456, -97.0892, contact_email="ops@example.com")
    assert client.headers["User-Agent"] == "forecast-tracker (ops@example.com)"
    assert client.headers["Accept"] == "application/geo+json"


def test_fetch_hourly_resolves_grid_url_before_each_poll(monkeypatch):
    old_url = f"{nws.BASE_URL}/gridpoints/TOP/32,81/forecast/hourly"
    new_url = f"{nws.BASE_URL}/gridpoints/EAX/10,20/forecast/hourly"
    points_url = f"{nws.BASE_URL}/points/39.7456,-97.0892"
    resolved_urls = [old_url, new_url]
    requests = []

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def get(self, url):
            requests.append(url)
            if url == points_url:
                return FakeResponse(
                    {"properties": {"forecastHourly": resolved_urls.pop(0)}},
                    content=b"points",
                )
            if url == old_url:
                return FakeResponse(
                    {
                        "properties": {
                            "periods": [{"number": 1, "temperature": 72}],
                            "generatedAt": "old-generation",
                        }
                    },
                    content=b"old-forecast",
                )
            if url == new_url:
                return FakeResponse(
                    {
                        "properties": {
                            "periods": [{"number": 1, "temperature": 75}],
                            "generatedAt": "new-generation",
                        }
                    },
                    content=b"new-forecast",
                )
            raise AssertionError(f"unexpected URL: {url}")

    monkeypatch.setattr(nws.httpx, "AsyncClient", FakeAsyncClient)

    client = nws.NWSClient(39.7456, -97.0892)
    first = asyncio.run(client.fetch_hourly())
    second = asyncio.run(client.fetch_hourly())

    assert first.grid_ref == "TOP/32,81"
    assert first.generated_at == "old-generation"
    assert second.grid_ref == "EAX/10,20"
    assert second.generated_at == "new-generation"
    assert requests == [points_url, old_url, points_url, new_url]


def test_fetch_hourly_retries_transient_weather_gov_errors(monkeypatch):
    hourly_url = f"{nws.BASE_URL}/gridpoints/TOP/32,81/forecast/hourly"
    points_url = f"{nws.BASE_URL}/points/39.7456,-97.0892"
    requests = []

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return None

        async def get(self, url):
            requests.append(url)
            if url == points_url and requests.count(points_url) == 1:
                raise httpx.ConnectError("temporary network wobble")
            if url == points_url:
                return FakeResponse({"properties": {"forecastHourly": hourly_url}})
            if url == hourly_url and requests.count(hourly_url) == 1:
                response = httpx.Response(
                    503,
                    request=httpx.Request("GET", hourly_url),
                )
                raise httpx.HTTPStatusError(
                    "weather.gov is temporarily unavailable",
                    request=response.request,
                    response=response,
                )
            if url == hourly_url:
                return FakeResponse(
                    {
                        "properties": {
                            "periods": [{"number": 1, "temperature": 72}],
                            "generatedAt": "generation-after-retry",
                        }
                    }
                )
            raise AssertionError(f"unexpected URL: {url}")

    monkeypatch.setattr(nws.httpx, "AsyncClient", FakeAsyncClient)
    monkeypatch.setattr(nws, "_retry_sleep", _no_sleep)

    client = nws.NWSClient(39.7456, -97.0892)
    forecast = asyncio.run(client.fetch_hourly())

    assert forecast.grid_ref == "TOP/32,81"
    assert forecast.generated_at == "generation-after-retry"
    assert requests == [points_url, points_url, hourly_url, hourly_url]
