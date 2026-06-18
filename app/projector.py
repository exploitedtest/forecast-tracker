"""Projector: drain sealed event chunks into the SQL query store.

Runs as a separate process from the API/poller (see docker-compose) so the
projection write load never touches the fetch hot path. Reads
``EVENT_DIR/ready/*.ndjson.gz`` and projects each record into the summary tables
(one transaction per chunk), then moves the chunk to ``processed/`` (the raw
archive) or ``failed/``.

Idempotent: ``poll_runs.event_id`` is UNIQUE, so re-projecting a chunk after a
crash between commit and file-move is a no-op. Target lag is minutes, not
immediate consistency.

    uv run python -m app.projector --once     # drain what's ready, then exit
    uv run python -m app.projector --loop      # drain on PROJECTOR_INTERVAL_SECONDS
    uv run python -m app.projector --rebuild   # reproject the whole archive into a fresh DB
"""
import argparse
import logging
import time
from pathlib import Path

from . import db, events, forecast
from .config import Settings, bootstrap_settings

log = logging.getLogger(__name__)


def _to_observation(record: dict, chunk_name: str, forecast_hours: int) -> db.Observation:
    """Turn one event record into a writable Observation, parsing the archived
    raw payload into forecast rows for successful polls."""
    status = record.get("status", "ok")
    if status == "ok":
        raw = events.decode_raw(record)
        # Summary projection only needs (target_hour, temperature, unit);
        # period_start / lead_time stay in the archived raw payload.
        rows = [
            (target_hour, temperature, unit)
            for target_hour, _period_start, _lead, temperature, unit
            in forecast.extract_rows(
                raw,
                generated_at=record.get("forecast_generated_at"),
                retrieved_at=forecast.parse_utc(record["retrieved_at"]),
                forecast_hours=forecast_hours,
            )
        ]
        # Reference back into the archived chunk rather than storing raw in SQL.
        raw_ref = f"{chunk_name}#{record['event_id']}"
    else:
        rows = []
        raw_ref = None
    return db.Observation(
        event_id=record["event_id"],
        source_type=record["source_type"],
        lat=record["lat"],
        lon=record["lon"],
        retrieved_at=record["retrieved_at"],
        forecast_generated_at=record.get("forecast_generated_at"),
        grid_ref=record.get("grid_ref"),
        payload_hash=record.get("payload_hash"),
        raw_payload_ref=raw_ref,
        status=status,
        error=record.get("error"),
        forecast_rows=rows,
    )


def project_chunk(path: Path, settings: Settings) -> tuple[int, int]:
    """Project one chunk's records in a single transaction. Raises on a
    malformed chunk so the caller can route it to ``failed/``."""
    observations = [
        _to_observation(record, path.name, settings.forecast_hours)
        for record in events.read_chunk(path)
    ]
    return db.project_observations(settings.db_path, observations)


def run_once(settings: Settings) -> tuple[int, int, int]:
    """Drain ready chunks (up to ~projector_batch_size records) into SQL.

    Returns ``(inserted, skipped, failed_chunks)``. ``skipped`` counts records
    already projected (idempotent re-reads)."""
    inserted = skipped = failed_chunks = processed_records = 0
    for path in events.iter_ready(settings.event_dir):
        try:
            chunk_inserted, chunk_skipped = project_chunk(path, settings)
        except Exception:
            log.exception("Could not project %s; moving to failed/", path.name)
            events.mark_failed(path, settings.event_dir)
            failed_chunks += 1
            continue
        events.mark_processed(path, settings.event_dir)
        inserted += chunk_inserted
        skipped += chunk_skipped
        processed_records += chunk_inserted + chunk_skipped
        # Bound work per pass so a huge backlog is drained in slices, letting the
        # --loop cadence breathe instead of holding one giant pass.
        if processed_records >= settings.projector_batch_size:
            break
    return inserted, skipped, failed_chunks


def run_rebuild(settings: Settings) -> tuple[int, int, int]:
    """Reproject the entire archive (``processed/`` + ``ready/``) into the
    configured DB without moving any files. Use after deleting/replacing an
    old database; idempotent via ``event_id``, and counts/min-max are
    order-independent so chunk order doesn't matter."""
    inserted = skipped = failed = 0
    for path in events.iter_all(settings.event_dir):
        try:
            chunk_inserted, chunk_skipped = project_chunk(path, settings)
        except Exception:
            log.exception("Skipping unparseable chunk during rebuild: %s", path.name)
            failed += 1
            continue
        inserted += chunk_inserted
        skipped += chunk_skipped
    return inserted, skipped, failed


def run_loop(settings: Settings) -> None:
    log.info(
        "Projector loop every %ds, draining %s -> %s",
        settings.projector_interval_seconds, settings.event_dir, settings.db_path,
    )
    while True:
        inserted, skipped, failed = run_once(settings)
        if inserted or skipped or failed:
            log.info(
                "Projected %d rows (%d duplicates skipped, %d chunks failed)",
                inserted, skipped, failed,
            )
        time.sleep(settings.projector_interval_seconds)


def main(argv=None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Project event chunks into SQL.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="drain ready chunks and exit")
    mode.add_argument("--loop", action="store_true", help="drain continuously")
    mode.add_argument("--rebuild", action="store_true",
                      help="reproject the whole archive into the configured DB")
    parser.add_argument("config_path", nargs="?", help="path to config.json")
    args = parser.parse_args(argv)

    # bootstrap_settings never raises: the projector only needs infra settings
    # (event_dir/db_path/forecast_hours), not a valid location list.
    settings = bootstrap_settings(args.config_path)
    db.init_db(settings.db_path)

    if args.loop:
        run_loop(settings)
        return
    run = run_rebuild if args.rebuild else run_once
    inserted, skipped, failed = run(settings)
    log.info(
        "Projected %d events (%d duplicates skipped, %d chunks failed)",
        inserted, skipped, failed,
    )


if __name__ == "__main__":
    main()
