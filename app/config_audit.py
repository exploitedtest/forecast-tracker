"""Offline config audit -- no network calls.

At 10k locations it's easy to write a config whose required request rate can't
finish one polling cadence, or to leave in duplicate coordinates. This catches
both statically, before deploy:

    uv run python -m app.config_audit [config-path]

Reports duplicates after 4-decimal normalization, unique location count,
estimated requests/hour and rows/hour, and whether NWS_REQUESTS_PER_SECOND can
theoretically complete one full cadence. Exits non-zero if infeasible, so CI can
gate on it.
"""
import json
import os
import sys
from dataclasses import dataclass

from .config import (
    DEFAULT_CONFIG_PATH,
    ConfigError,
    Location,
    load_settings,
    normalize_coord,
)


@dataclass
class AuditReport:
    raw_count: int
    unique_count: int
    duplicates: int
    invalid_entries: int
    poll_interval_minutes: int
    points_refresh_hours: int
    forecast_hours: int
    configured_rps: float
    hourly_fetch_reqs_per_hour: float
    points_reqs_per_hour: float
    observations_per_hour: float        # forecast-hour observations processed (firehose)
    summary_rows_per_hour: float        # new SQL summary rows (steady state)
    required_rps_for_cadence: float

    @property
    def total_reqs_per_hour(self) -> float:
        return self.hourly_fetch_reqs_per_hour + self.points_reqs_per_hour

    @property
    def feasible(self) -> bool:
        return self.configured_rps >= self.required_rps_for_cadence


def _raw_pairs(cfg: dict) -> list:
    if "locations" in cfg and isinstance(cfg["locations"], list):
        return cfg["locations"]
    if cfg.get("location"):
        return [cfg["location"]]
    return []


def audit(config_path: str | None = None) -> AuditReport:
    """Compute the audit. Raises ConfigError if the file can't be parsed or
    validated (so the caller reports the same failure the server would hit)."""
    path = config_path or os.environ.get("CONFIG_PATH", DEFAULT_CONFIG_PATH)
    with open(path) as f:
        cfg = json.load(f)

    raw_pairs = _raw_pairs(cfg)
    keys: list[str] = []
    invalid = 0
    for pair in raw_pairs:
        try:
            keys.append(Location(normalize_coord(pair["lat"]), normalize_coord(pair["lon"])).key())
        except (KeyError, TypeError, ValueError):
            invalid += 1
    unique = list(dict.fromkeys(keys))

    # load_settings validates and applies env/defaults for the budget math.
    settings = load_settings(path)
    n = len(settings.locations)

    polls_per_hour_each = 60 / settings.poll_interval_minutes
    hourly_fetch_reqs = n * polls_per_hour_each
    points_reqs = n / settings.points_refresh_hours  # amortized refresh
    # Firehose: every poll extracts forecast_hours observations.
    observations_per_hour = hourly_fetch_reqs * settings.forecast_hours
    # SQL summary: as the 72h window advances, ~1 new target_hour enters per
    # location per wall-clock hour, regardless of poll frequency (revisions add
    # sample edges on top, scaling with actual NWS revision rate).
    summary_rows_per_hour = float(n)

    # To complete one cadence: do n hourly fetches plus the points refreshes that
    # fall due within the interval, inside one interval's worth of seconds.
    interval_seconds = settings.poll_interval_minutes * 60
    points_due_in_interval = n * (
        settings.poll_interval_minutes / (settings.points_refresh_hours * 60)
    )
    required_rps = (n + points_due_in_interval) / interval_seconds

    return AuditReport(
        raw_count=len(raw_pairs),
        unique_count=len(unique),
        duplicates=len(raw_pairs) - invalid - len(unique),
        invalid_entries=invalid,
        poll_interval_minutes=settings.poll_interval_minutes,
        points_refresh_hours=settings.points_refresh_hours,
        forecast_hours=settings.forecast_hours,
        configured_rps=settings.nws_requests_per_second,
        hourly_fetch_reqs_per_hour=hourly_fetch_reqs,
        points_reqs_per_hour=points_reqs,
        observations_per_hour=observations_per_hour,
        summary_rows_per_hour=summary_rows_per_hour,
        required_rps_for_cadence=required_rps,
    )


def format_report(report: AuditReport) -> str:
    lines = [
        "Config audit (offline -- no network calls)",
        f"  locations (raw entries):   {report.raw_count}",
        f"  unique after normalize:    {report.unique_count}",
        f"  exact duplicates dropped:  {report.duplicates}",
        f"  invalid entries:           {report.invalid_entries}",
        f"  poll interval:             {report.poll_interval_minutes} min",
        f"  /points refresh:           {report.points_refresh_hours} h",
        "  provider budget:",
        f"    hourly-fetch req/hour:   {report.hourly_fetch_reqs_per_hour:,.1f}",
        f"    /points     req/hour:    {report.points_reqs_per_hour:,.1f}",
        f"    total       req/hour:    {report.total_reqs_per_hour:,.1f}"
        f"  (~{report.total_reqs_per_hour / 3600:.2f} req/s)",
        "  storage:",
        f"    forecast-hour obs/hour:  {report.observations_per_hour:,.0f}  (firehose, archived)",
        f"    new SQL summary rows/hr: ~{report.summary_rows_per_hour:,.0f}  (steady state; +1 hour/location)",
        "  cadence feasibility:",
        f"    required rate:           {report.required_rps_for_cadence:.2f} req/s",
        f"    configured rate:         {report.configured_rps:.2f} req/s",
        f"    can finish one cadence:  {'YES' if report.feasible else 'NO -- raise NWS_REQUESTS_PER_SECOND or interval'}",
    ]
    return "\n".join(lines)


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    config_path = args[0] if args else None
    try:
        report = audit(config_path)
    except FileNotFoundError:
        print(f"Config file not found: {config_path or DEFAULT_CONFIG_PATH}", file=sys.stderr)
        return 2
    except (ConfigError, json.JSONDecodeError) as exc:
        print(f"Invalid config: {exc}", file=sys.stderr)
        return 2
    print(format_report(report))
    return 0 if report.feasible else 1


if __name__ == "__main__":
    raise SystemExit(main())
