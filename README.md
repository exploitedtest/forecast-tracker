# Forecast Tracker

Tracks how weather.gov hourly temperature forecasts for a single location change over
time, and exposes an API to query the highest and lowest forecast recorded for a
given UTC date and hour.

## Quick start

```sh
docker compose up --build
```

The API serves on http://localhost:8000; the SQLite database persists in the
bind-mounted `./data`. Edit `config.json` to point at your own location. Then:

```sh
curl "http://localhost:8000/forecasts/extremes?lat=39.7456&lon=-97.0892&date=$(date -u +%F)&hour=20"
```

Plain Docker, and a tighter poll interval for testing:

```sh
docker build -t forecast-tracker . && docker run --rm -p 8000:8000 -v "$(pwd)/data:/app/data" forecast-tracker
POLL_INTERVAL_MINUTES=1 docker compose up --build
```

Dependencies are managed with `uv`; `uv.lock` is committed so local installs
and Docker builds resolve the same package graph.

## How it works

- On startup, and roughly every `poll_interval_minutes` thereafter (default 60),
  the service fetches the hourly forecast for the configured location from
  weather.gov. Poll sleeps include +/- 10% jitter.
- The cadence survives restarts: the poller reads the last poll time from the
  database and waits out the remainder of the interval instead of polling
  immediately.
- Each fetch is recorded as a **poll run**: the gzip-compressed raw response,
  a content hash, the provider's generation timestamp, and the serving grid cell.
- The next 72 hourly temperatures are extracted into a `forecasts` table.
  Snapshots are append-only — the same target hour accumulates one row per
  poll, which is what lets us see forecast variation.
- `GET /forecasts/extremes` returns the min/max temperature recorded for a
  location + UTC date + hour.

## Configuration

`config.json` ships with working defaults so the app runs immediately after
cloning; it is a tracked file, so your edits will show in `git status`. The
usual alternatives (gitignored copy of a sample file, or a layered local
override) keep edits out of git but add setup steps this scope doesn't
justify. Settings are validated at startup — a bad or missing config fails
fast naming the offending key. Path overridable via `CONFIG_PATH`:

```json
{
  "location": {
    "lat": "39.7456",
    "lon": "-97.0892"
  },
  "poll_interval_minutes": 60
}
```

An optional `db_path` key sets the SQLite file path (default `data/forecasts.db`).

Environment variable overrides (take precedence over `config.json`):

- `POLL_INTERVAL_MINUTES` — polling interval
- `DB_PATH` — SQLite file path
- `NWS_USER_AGENT_EMAIL` — optional contact email for the weather.gov
  User-Agent header (NWS asks for contact info). Env-only so it isn't
  committed: copy `sample.env` to `.env` (gitignored; compose reads it).

## Data model

```
poll_runs    one row per fetch: source_type, lat, lon, retrieved_at,
             forecast_generated_at, grid_ref, payload_hash, raw_payload (gzip blob)
forecasts    one row per (run, target hour): run_id, lat, lon, target_hour (UTC),
             period_start (UTC), lead_time_hours, temperature, unit
```

Timestamps split by whose clock they're on: `retrieved_at` is ours,
`forecast_generated_at` and `period_start` are the provider's. `target_hour`
is `period_start` floored to the hour — the bucket queries group on; the two
differ only for a partial first period. `lead_time_hours` is `period_start -
forecast_generated_at`, provider timestamps only, so polling cadence can't
distort it. Raw payloads are stored verbatim so `forecasts` can be rebuilt or
extended later without losing history — you can't re-poll the past.

## Querying

```sh
curl "http://localhost:8000/forecasts/extremes?lat=39.7456&lon=-97.0892&date=2026-06-10&hour=18"
```

```json
{
  "location": {"lat": 39.7456, "lon": -97.0892},
  "target_hour_utc": "2026-06-10T18:00:00+00:00",
  "highest": 84.0,
  "lowest": 81.0,
  "unit": "F",
  "samples": 5,
  "polls": 9
}
```

- `polls` — total snapshots stored that cover this hour
- `samples` — distinct provider forecast generations among them, i.e. how many
  times weather.gov actually revised this hour's forecast while we watched

Repeated polls of an unchanged forecast carry identical temperatures, so they
can't skew min/max. A non-matching lat/lon returns 400; no recorded data for
the date/hour returns 404. Health check at `GET /health`.

To verify against live data, run with `POLL_INTERVAL_MINUTES=1` for a few
minutes, then inspect the database directly:

```sh
# one row per poll
sqlite3 data/forecasts.db "SELECT run_id, retrieved_at, forecast_generated_at, grid_ref FROM poll_runs;"

# partial first periods: provider's exact start vs. the floored bucket hour
sqlite3 data/forecasts.db "SELECT run_id, target_hour, period_start, lead_time_hours, temperature
                           FROM forecasts WHERE period_start != target_hour;"
```

Expect `polls` to climb with every fetch while `samples` stays put until NWS
publishes a new forecast generation.

## Assumptions

1. **Single tracked location** — the spec's config is one `location` object,
   not a list.
2. **The query endpoint only serves recorded data**; it never fetches on demand.
3. **Coordinate matching** — parsed and rounded to 4 decimal places
   (weather.gov's precision) at every boundary so comparisons are consistent.
4. **Hours are UTC.** Provider period starts are normalized to UTC; each row
   stores the exact `period_start` plus `target_hour` floored to the containing
   hour (flooring, not rounding, since periods are intervals). Query `date`/
   `hour` are UTC per the spec.
5. **Temperature units** are stored and echoed, not converted; min/max assumes
   a consistent unit per location.
6. **"Next 72 hours" = first 72 hourly periods** returned (weather.gov returns ~156).
7. **Append-only, raw-first.** Every poll stores the raw payload even if
   unchanged — "no update" is itself an observation. Retained indefinitely:
   ~100 KB/day compressed, a few MB/month, so cleanup would add more machinery
   than value.
8. **Lead times can be slightly negative** for the first period (NWS sometimes
   stamps generation a few minutes into it); left unclamped as it reflects the
   provider's output.
9. **SQLite, accessed synchronously** — small writes, indexed reads; WAL mode
   keeps the poller and API from contending.
10. **Failure handling favors self-healing** — NWS calls retry transient errors
    with randomized exponential backoff ([tenacity](https://tenacity.readthedocs.io/en/latest/));
    a still-failed poll logs and retries next interval. The gridpoint URL is
    re-resolved each poll.
11. **A forecast is for a grid cell, not a point** — weather.gov snaps
    coordinates to a ~2.5 km grid cell, and NWS can reassign cells over time;
    `grid_ref` is recorded on every run so a reassignment shows as a visible
    discontinuity rather than silently splicing two cells' histories.

## Running tests

```sh
uv sync
uv run pytest -q
```

## Nice to have (cut for time)

- **Backfill script** — re-derive the `forecasts` table from stored raw payloads
  when the parser or schema changes.
- **Multiple locations** — a `locations` table with surrogate keys, config as a
  list, one poll task per location.
- **Dedupe toggle on the endpoint** — only useful if aggregations beyond
  min/max are added.
- **Ground-truth observations and accuracy scoring** — ingest station data as a
  second `source_type`; score forecast error by lead time in a recomputable
  `(run_id, scorer_version)` table.
- **Production retention policy** — explicit retention or rollups if a
  long-running deployment justifies them.
- **Schema migrations** — schema is create-if-not-exists only; delete the old
  database rather than migrating.
