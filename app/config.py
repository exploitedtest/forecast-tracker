import json
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    lat: float
    lon: float
    poll_interval_minutes: int
    db_path: str
    retention_days: int = 30   # 0 disables pruning
    forecast_hours: int = 72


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
        retention_days=int(
            os.environ.get("RETENTION_DAYS", cfg.get("retention_days", 30))
        ),
    )
