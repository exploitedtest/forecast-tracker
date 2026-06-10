"""Startup settings: JSON config file plus environment overrides."""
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


class ConfigError(RuntimeError):
    """Raised when startup configuration is missing or invalid."""


def normalize_coord(value) -> float:
    """Parse a coordinate (string or number) and round to 4 decimal places.

    All coordinates -- configured, stored, and queried -- pass through this
    function so that equality comparisons are consistent.
    """
    return round(float(value), 4)


def load_settings() -> Settings:
    """Load and validate Settings from the JSON config at CONFIG_PATH
    (default config.json). Raises ConfigError on missing or invalid config."""
    config_path = os.environ.get("CONFIG_PATH", "config.json")
    try:
        with open(config_path) as f:
            cfg = json.load(f)
    except FileNotFoundError:
        raise ConfigError(f"Config file not found: {config_path}") from None
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSON in {config_path}: {exc}") from None

    location = cfg.get("location") or {}
    try:
        lat = normalize_coord(location["lat"])
        lon = normalize_coord(location["lon"])
    except (KeyError, TypeError, ValueError):
        raise ConfigError(
            f"{config_path} must contain numeric location.lat and location.lon"
        ) from None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ConfigError("location.lat/lon out of range")

    poll_interval_minutes = int(
        os.environ.get("POLL_INTERVAL_MINUTES", cfg.get("poll_interval_minutes", 60))
    )
    if poll_interval_minutes <= 0:
        raise ConfigError("poll_interval_minutes must be positive")

    return Settings(
        lat=lat,
        lon=lon,
        poll_interval_minutes=poll_interval_minutes,
        db_path=os.environ.get("DB_PATH", cfg.get("db_path", "data/forecasts.db")),
        user_agent_email=os.environ.get("NWS_USER_AGENT_EMAIL") or None,
    )
