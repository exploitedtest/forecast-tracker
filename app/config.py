"""Startup settings: JSON config file plus environment overrides.

The config file is reloaded at runtime (see ``LiveConfig``), so loading is
written to be safe to call repeatedly and to fail loudly-but-recoverably: a
missing, malformed, or partially-written file raises ``ConfigError`` rather
than returning half a config, and callers decide whether that is fatal.
"""
import json
import logging
import os
from dataclasses import dataclass, replace

log = logging.getLogger(__name__)

DEFAULT_CONFIG_PATH = "config.json"
DEFAULT_DB_PATH = "data/forecasts.db"
DEFAULT_POLL_INTERVAL_MINUTES = 60

# Scaling defaults (see the 10k-location plan). All env-overridable.
DEFAULT_MAX_OUTSTANDING_NWS_REQUESTS = 32
DEFAULT_NWS_REQUESTS_PER_SECOND = 4.0
DEFAULT_POINTS_REFRESH_HOURS = 24
DEFAULT_EVENT_DIR = "data/events"
DEFAULT_EVENT_CHUNK_MAX_SECONDS = 60
DEFAULT_EVENT_CHUNK_MAX_RECORDS = 1000
DEFAULT_PROJECTOR_INTERVAL_SECONDS = 60
DEFAULT_PROJECTOR_BATCH_SIZE = 5000


@dataclass(frozen=True)
class Location:
    """A single tracked coordinate. Frozen so it is hashable and can live in a
    set for fast "do we track this?" membership checks."""

    lat: float
    lon: float

    def key(self) -> str:
        """Stable string identity for a location.

        Coordinates are already normalized to 4 decimals (see
        ``normalize_coord``), so this is a canonical key the scheduler, grid
        cache, and event records can share. Formatting with a fixed precision
        keeps ``-0.0`` and ``0.0`` from producing different keys.
        """
        return f"{self.lat:.4f},{self.lon:.4f}"


@dataclass(frozen=True)
class Settings:
    locations: tuple[Location, ...]
    poll_interval_minutes: int
    db_path: str
    forecast_hours: int = 72
    user_agent_email: str | None = None
    # Provider request budget.
    max_outstanding_nws_requests: int = DEFAULT_MAX_OUTSTANDING_NWS_REQUESTS
    nws_requests_per_second: float = DEFAULT_NWS_REQUESTS_PER_SECOND
    points_refresh_hours: int = DEFAULT_POINTS_REFRESH_HOURS
    # Event store + projector.
    event_dir: str = DEFAULT_EVENT_DIR
    event_chunk_max_seconds: int = DEFAULT_EVENT_CHUNK_MAX_SECONDS
    event_chunk_max_records: int = DEFAULT_EVENT_CHUNK_MAX_RECORDS
    projector_interval_seconds: int = DEFAULT_PROJECTOR_INTERVAL_SECONDS
    projector_batch_size: int = DEFAULT_PROJECTOR_BATCH_SIZE


class ConfigError(RuntimeError):
    """Raised when configuration is missing or invalid."""


def normalize_coord(value) -> float:
    """Parse a coordinate (string or number) and round to 4 decimal places.

    All coordinates -- configured, stored, and queried -- pass through this
    function so that equality comparisons are consistent.
    """
    return round(float(value), 4)


def _parse_location(raw, *, where: str) -> Location:
    """Validate one ``{"lat": ..., "lon": ...}`` mapping into a Location."""
    try:
        lat = normalize_coord(raw["lat"])
        lon = normalize_coord(raw["lon"])
    except (KeyError, TypeError, ValueError):
        raise ConfigError(
            f"{where} must contain numeric lat and lon"
        ) from None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ConfigError(f"{where} lat/lon out of range")
    return Location(lat=lat, lon=lon)


def _parse_locations(cfg: dict, config_path: str) -> tuple[Location, ...]:
    """Read the location(s) from a parsed config.

    Accepts either the original single ``location`` object or the newer
    ``locations`` array, so existing single-location configs keep working.
    Duplicate coordinates are collapsed; order is otherwise preserved.
    """
    if "locations" in cfg:
        raw_list = cfg["locations"]
        if not isinstance(raw_list, list) or not raw_list:
            raise ConfigError(
                f"{config_path}: 'locations' must be a non-empty array"
            )
        parsed = [
            _parse_location(item, where=f"{config_path} locations[{i}]")
            for i, item in enumerate(raw_list)
        ]
    else:
        parsed = [
            _parse_location(cfg.get("location") or {}, where=f"{config_path} location")
        ]

    # Preserve first-seen order while dropping exact duplicates.
    seen: dict[Location, None] = dict.fromkeys(parsed)
    return tuple(seen)


def _resolve_poll_interval(cfg: dict | None) -> int:
    cfg = cfg or {}
    poll_interval_minutes = int(
        os.environ.get(
            "POLL_INTERVAL_MINUTES",
            cfg.get("poll_interval_minutes", DEFAULT_POLL_INTERVAL_MINUTES),
        )
    )
    if poll_interval_minutes <= 0:
        raise ConfigError("poll_interval_minutes must be positive")
    return poll_interval_minutes


def _resolve_db_path(cfg: dict | None) -> str:
    cfg = cfg or {}
    return os.environ.get("DB_PATH", cfg.get("db_path", DEFAULT_DB_PATH))


def _resolve_number(cfg: dict, *, env: str, key: str, default, cast, positive=True):
    """Resolve a numeric setting from env (highest precedence), then config,
    then default, casting and validating with one shared code path so every
    tunable reports errors the same way."""
    raw = os.environ.get(env, cfg.get(key, default))
    try:
        value = cast(raw)
    except (TypeError, ValueError):
        raise ConfigError(f"{key} must be a number (got {raw!r})") from None
    if positive and value <= 0:
        raise ConfigError(f"{key} must be positive")
    return value


def _resolve_scaling(cfg: dict | None) -> dict:
    """The scheduler/event/projector tunables, resolved together so
    ``load_settings`` and ``bootstrap_settings`` stay in sync."""
    cfg = cfg or {}
    event_dir = os.environ.get("EVENT_DIR", cfg.get("event_dir", DEFAULT_EVENT_DIR))
    return {
        "max_outstanding_nws_requests": _resolve_number(
            cfg, env="MAX_OUTSTANDING_NWS_REQUESTS", key="max_outstanding_nws_requests",
            default=DEFAULT_MAX_OUTSTANDING_NWS_REQUESTS, cast=int,
        ),
        "nws_requests_per_second": _resolve_number(
            cfg, env="NWS_REQUESTS_PER_SECOND", key="nws_requests_per_second",
            default=DEFAULT_NWS_REQUESTS_PER_SECOND, cast=float,
        ),
        "points_refresh_hours": _resolve_number(
            cfg, env="POINTS_REFRESH_HOURS", key="points_refresh_hours",
            default=DEFAULT_POINTS_REFRESH_HOURS, cast=int,
        ),
        "event_dir": event_dir,
        "event_chunk_max_seconds": _resolve_number(
            cfg, env="EVENT_CHUNK_MAX_SECONDS", key="event_chunk_max_seconds",
            default=DEFAULT_EVENT_CHUNK_MAX_SECONDS, cast=int,
        ),
        "event_chunk_max_records": _resolve_number(
            cfg, env="EVENT_CHUNK_MAX_RECORDS", key="event_chunk_max_records",
            default=DEFAULT_EVENT_CHUNK_MAX_RECORDS, cast=int,
        ),
        "projector_interval_seconds": _resolve_number(
            cfg, env="PROJECTOR_INTERVAL_SECONDS", key="projector_interval_seconds",
            default=DEFAULT_PROJECTOR_INTERVAL_SECONDS, cast=int,
        ),
        "projector_batch_size": _resolve_number(
            cfg, env="PROJECTOR_BATCH_SIZE", key="projector_batch_size",
            default=DEFAULT_PROJECTOR_BATCH_SIZE, cast=int,
        ),
    }


def load_settings(config_path: str | None = None) -> Settings:
    """Load and validate Settings from the JSON config at ``config_path``
    (default: the ``CONFIG_PATH`` env var, else ``config.json``).

    Raises ConfigError on a missing, malformed, partially-written, or
    semantically-invalid config so callers can distinguish "no good config
    yet" from a successfully loaded one.
    """
    config_path = config_path or os.environ.get("CONFIG_PATH", DEFAULT_CONFIG_PATH)
    try:
        with open(config_path) as f:
            cfg = json.load(f)
    except FileNotFoundError:
        raise ConfigError(f"Config file not found: {config_path}") from None
    except json.JSONDecodeError as exc:
        # Also the partial-write case: an editor mid-save leaves truncated JSON.
        raise ConfigError(f"Invalid JSON in {config_path}: {exc}") from None

    if not isinstance(cfg, dict):
        raise ConfigError(f"{config_path}: top-level config must be an object")

    return Settings(
        locations=_parse_locations(cfg, config_path),
        poll_interval_minutes=_resolve_poll_interval(cfg),
        db_path=_resolve_db_path(cfg),
        user_agent_email=os.environ.get("NWS_USER_AGENT_EMAIL") or None,
        **_resolve_scaling(cfg),
    )


def bootstrap_settings(config_path: str | None = None) -> Settings:
    """Settings for server startup that never raises.

    On a valid config this is just ``load_settings``. On an invalid one it logs
    a warning and returns infra defaults (env/built-in) with *no* locations, so
    the server still boots; the poller's reload loop then picks the config up as
    soon as it parses cleanly. This is what keeps a bad config from crashing the
    process.
    """
    try:
        return load_settings(config_path)
    except ConfigError as exc:
        log.warning(
            "Config invalid at startup (%s); booting with no tracked locations "
            "-- the poller will load it once the file is valid",
            exc,
        )
        return Settings(
            locations=(),
            poll_interval_minutes=_resolve_poll_interval(None),
            db_path=_resolve_db_path(None),
            user_agent_email=os.environ.get("NWS_USER_AGENT_EMAIL") or None,
            **_resolve_scaling(None),
        )


class LiveConfig:
    """A shared, hot-reloadable holder of the current ``Settings``.

    The poller calls :meth:`refresh` once per cycle and the API reads
    :attr:`settings` per request, so editing ``config.json`` on a running
    server (e.g. a bind-mounted file in Docker) takes effect without a restart.

    A failed reload -- missing file, malformed JSON, a partial save in flight --
    is logged and ignored, leaving the last good settings in place. ``db_path``
    is intentionally pinned to the bootstrap value: the database is opened
    against it at startup, so swapping it at runtime would silently split data
    across files.
    """

    def __init__(self, settings: Settings, config_path: str | None = None):
        self._settings = settings
        self._config_path = config_path or os.environ.get(
            "CONFIG_PATH", DEFAULT_CONFIG_PATH
        )
        self._db_path = settings.db_path

    @property
    def settings(self) -> Settings:
        return self._settings

    def refresh(self) -> bool:
        """Reload from disk. Returns True if a *valid* config was read (whether
        or not it changed), False if the file was missing/invalid and the
        previous settings were kept."""
        try:
            new = load_settings(self._config_path)
        except ConfigError as exc:
            log.warning(
                "Config reload failed (%s); keeping previous config "
                "(%d location(s))",
                exc,
                len(self._settings.locations),
            )
            return False

        new = replace(new, db_path=self._db_path)
        if new != self._settings:
            log.info(
                "Config reloaded: %d location(s), poll interval %dm",
                len(new.locations),
                new.poll_interval_minutes,
            )
            self._settings = new
        return True
