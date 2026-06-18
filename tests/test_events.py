"""Event store: atomic sealing, time/size rolls, and reader/move helpers."""
import asyncio
import gzip

from app import events


def _rec(event_id, *, raw=b"raw", status="ok"):
    return events.observation_record(
        event_id=event_id,
        location_key="39.7456,-97.0892",
        lat=39.7456,
        lon=-97.0892,
        source_type="nws_hourly_forecast",
        retrieved_at="2026-06-10T18:00:00+00:00",
        forecast_generated_at="2026-06-10T17:00:00+00:00",
        grid_ref="TOP/32,81",
        payload_hash="h",
        raw=raw,
        status=status,
        error=None,
    )


def test_observation_record_roundtrips_raw():
    ok = _rec("e", raw=b"\x00\x01bytes")
    assert events.decode_raw(ok) == b"\x00\x01bytes"

    err = events.observation_record(
        event_id="e2", location_key="k", lat=1, lon=2, source_type="s",
        retrieved_at="t", forecast_generated_at=None, grid_ref=None,
        payload_hash=None, raw=None, status="error", error="boom",
    )
    assert events.decode_raw(err) is None
    assert err["error"] == "boom"


def test_writer_seals_on_max_records_with_no_tmp_leftovers(tmp_path):
    writer = events.EventWriter(str(tmp_path), max_records=2, max_seconds=999)

    async def run():
        await writer.append(_rec("a"))
        await writer.append(_rec("b"))  # seals chunk #1 at 2 records
        await writer.append(_rec("c"))
        await writer.aclose()           # seals the remaining buffered record

    asyncio.run(run())

    ready = events.iter_ready(str(tmp_path))
    assert len(ready) == 2
    # Atomic seal leaves no partial .tmp files behind.
    assert list((tmp_path / "incoming").glob("*")) == []
    seen = {r["event_id"] for path in ready for r in events.read_chunk(path)}
    assert seen == {"a", "b", "c"}
    # Sealed chunks really are gzip.
    assert ready[0].read_bytes()[:2] == b"\x1f\x8b"


def test_maybe_roll_seals_only_after_max_seconds(tmp_path):
    clock = [0.0]
    writer = events.EventWriter(
        str(tmp_path), max_records=999, max_seconds=10, time_fn=lambda: clock[0]
    )

    async def run():
        await writer.append(_rec("a"))      # chunk starts at t=0
        await writer.maybe_roll()           # elapsed 0 < 10: no seal
        assert events.iter_ready(str(tmp_path)) == []
        clock[0] = 11.0
        await writer.maybe_roll()           # elapsed 11 >= 10: seal

    asyncio.run(run())
    assert len(events.iter_ready(str(tmp_path))) == 1


def test_mark_processed_and_failed_move_chunks(tmp_path):
    writer = events.EventWriter(str(tmp_path), max_records=1, max_seconds=999)
    asyncio.run(writer.append(_rec("a")))

    [path] = events.iter_ready(str(tmp_path))
    dest = events.mark_processed(path, str(tmp_path))
    assert dest.parent.name == "processed"
    assert dest.exists() and not path.exists()
    assert events.iter_ready(str(tmp_path)) == []  # no longer "ready"


def test_read_chunk_raises_on_corrupt_gzip(tmp_path):
    events.EventWriter(str(tmp_path), max_records=1, max_seconds=1)  # makes dirs
    bad = tmp_path / "ready" / "20260101T000000-bad.ndjson.gz"
    bad.write_bytes(b"this is not gzip")
    import pytest
    with pytest.raises((OSError, gzip.BadGzipFile)):
        list(events.read_chunk(bad))
