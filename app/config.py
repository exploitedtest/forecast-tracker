import json
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    lat: float
    lon: float
    poll_interval_minutes: int
    db_path: str
    forecast_hours: int = 72
    user_agent_email: str | None = None


def normalize_coord(value) -> float:
    """Parse a coordinate (string or number) and round to 4 decimal places.

    All coordinates -- configured, stored, and queried -- pass through this
    function so that equality comparisons are consistent.
    """
    return round(float(value), 4)


def load_settings() -> Settings:
    config_path = os.environ.get("CONFIG_PATH", "config.json")
    with open(config_path) as f:
        cfg = json.load(f)

    location = cfg["location"]
    return Settings(
        lat=normalize_coord(location["lat"]),
        lon=normalize_coord(location["lon"]),
        poll_interval_minutes=int(
            os.environ.get("POLL_INTERVAL_MINUTES", cfg.get("poll_interval_minutes", 60))
        ),
        db_path=os.environ.get("DB_PATH", cfg.get("db_path", "data/forecasts.db")),
        user_agent_email=os.environ.get("NWS_USER_AGENT_EMAIL") or None,
    )
