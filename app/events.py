"""Append-only event store: gzip-compressed NDJSON chunk files.

This is the raw firehose, deliberately *off* SQL. Fetch workers emit one record
per poll (success or failure); records are buffered and written as chunks. The
hot path only ever does a sequential append, never a SQL write, so the 720k
forecast rows/hour a 10k-location poll produces can't stall fetching.

Layout under ``EVENT_DIR``:
    incoming/   chunks being written (``*.tmp``)
    ready/      sealed chunks awaiting projection
    processed/  chunks projected into SQL (this is the raw archive)
    failed/     chunks the projector could not parse

Sealing is atomic: a chunk is written to ``incoming/<name>.tmp`` then
``os.replace``-d into ``ready/<name>`` (rename within a filesystem is atomic), so
the projector never sees a half-written chunk -- the same partial-write safety
the config loader has.
"""
import asyncio
import base64
import gzip
import json
import os
import time
import uuid
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path

READY_SUFFIX = ".ndjson.gz"
SUBDIRS = ("incoming", "ready", "processed", "failed")


def observation_record(
    *,
    event_id: str,
    location_key: str,
    lat: float,
    lon: float,
    source_type: str,
    retrieved_at: str,
    forecast_generated_at: str | None,
    grid_ref: str | None,
    payload_hash: str | None,
    raw: bytes | None,
    status: str,
    error: str | None,
) -> dict:
    """Build one JSON-serializable event record.

    Raw payload bytes are base64-encoded (not pre-gzipped: the chunk file is
    already gzip, so a second compression buys nothing). Failures carry
    ``status='error'`` + ``error`` and no payload -- they are first-class events
    so the projector can build a failure ledger.
    """
    return {
        "event_id": event_id,
        "location_key": location_key,
        "lat": lat,
        "lon": lon,
        "source_type": source_type,
        "retrieved_at": retrieved_at,
        "forecast_generated_at": forecast_generated_at,
        "grid_ref": grid_ref,
        "payload_hash": payload_hash,
        "status": status,
        "error": error,
        "raw_b64": base64.b64encode(raw).decode("ascii") if raw is not None else None,
    }


def decode_raw(record: dict) -> bytes | None:
    raw_b64 = record.get("raw_b64")
    return base64.b64decode(raw_b64) if raw_b64 else None


def _ensure_dirs(event_dir: Path) -> None:
    for sub in SUBDIRS:
        (event_dir / sub).mkdir(parents=True, exist_ok=True)


class EventWriter:
    """Buffers records and seals them into ready chunks on size/time thresholds.

    A single writer instance is shared by all workers; ``append`` is guarded by
    a lock so concurrent workers can't interleave a flush. Flushes are infrequent
    (default: every 1000 records or 60s), so the lock is essentially uncontended.
    """

    def __init__(
        self,
        event_dir: str,
        *,
        max_records: int,
        max_seconds: float,
        time_fn=time.monotonic,
    ):
        self._dir = Path(event_dir)
        _ensure_dirs(self._dir)
        self._max_records = max_records
        self._max_seconds = max_seconds
        self._time = time_fn
        self._buffer: list[dict] = []
        self._chunk_started: float | None = None
        self._lock = asyncio.Lock()

    def _elapsed(self) -> float:
        return 0.0 if self._chunk_started is None else self._time() - self._chunk_started

    async def append(self, record: dict) -> None:
        async with self._lock:
            if not self._buffer:
                self._chunk_started = self._time()
            self._buffer.append(record)
            if (
                len(self._buffer) >= self._max_records
                or self._elapsed() >= self._max_seconds
            ):
                self._flush_locked()

    async def maybe_roll(self) -> None:
        """Seal a partially-full chunk once it has aged past ``max_seconds`` so a
        trickle of records doesn't sit unprojected. Called periodically by the
        scheduler."""
        async with self._lock:
            if self._buffer and self._elapsed() >= self._max_seconds:
                self._flush_locked()

    async def aclose(self) -> None:
        """Flush any buffered records on shutdown so nothing is lost."""
        async with self._lock:
            if self._buffer:
                self._flush_locked()

    def _flush_locked(self) -> None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        name = f"{stamp}-{uuid.uuid4().hex}{READY_SUFFIX}"
        tmp_path = self._dir / "incoming" / (name + ".tmp")
        ready_path = self._dir / "ready" / name

        with gzip.open(tmp_path, "wt", encoding="utf-8") as f:
            for record in self._buffer:
                f.write(json.dumps(record) + "\n")
        os.replace(tmp_path, ready_path)  # atomic seal

        self._buffer = []
        self._chunk_started = None


# --------------------------------------------------------------------------- #
# Reader side (projector)
# --------------------------------------------------------------------------- #


def _chunks_in(event_dir: str, subdir: str) -> list[Path]:
    d = Path(event_dir) / subdir
    return sorted(d.glob(f"*{READY_SUFFIX}")) if d.exists() else []


def iter_ready(event_dir: str) -> list[Path]:
    """Sealed chunks awaiting projection, oldest first (names are timestamped)."""
    return _chunks_in(event_dir, "ready")


def iter_processed(event_dir: str) -> list[Path]:
    """Already-projected chunks -- the raw archive."""
    return _chunks_in(event_dir, "processed")


def iter_all(event_dir: str) -> list[Path]:
    """Every chunk (processed + ready), oldest first, for a full rebuild."""
    return sorted(
        iter_processed(event_dir) + iter_ready(event_dir), key=lambda p: p.name
    )


def read_chunk(path: Path) -> Iterator[dict]:
    """Yield records from a sealed chunk. Raises on malformed JSON/gzip so the
    projector can route the chunk to ``failed/``."""
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def _move(path: Path, event_dir: str, subdir: str) -> Path:
    dest = Path(event_dir) / subdir / path.name
    os.replace(path, dest)
    return dest


def mark_processed(path: Path, event_dir: str) -> Path:
    return _move(path, event_dir, "processed")


def mark_failed(path: Path, event_dir: str) -> Path:
    return _move(path, event_dir, "failed")
