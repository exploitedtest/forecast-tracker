# Forecast Tracker

Tracks how weather.gov hourly temperature forecasts change over time for one or
more locations, and exposes an API to query the highest and lowest forecast
recorded for a given UTC date and hour.

## Quick start

```sh
docker compose up --build
```

The API serves on http://localhost:8000; the SQLite database persists in the
bind-mounted `./data`. Edit `config.json` to point at your own location(s) --
it is bind-mounted into the container, and the scheduler reloads it on a timer,
so edits take effect on the running server without a rebuild or restart. Then:

```sh
curl "http://localhost:8000/forecasts/extremes?lat=39.7456&lon=-97.0892&date=$(date -u +%F)&hour=20"
```

Plain Docker, and a tighter poll interval for testing:

```sh
docker build -t forecast-tracker . && docker run --rm -p 8000:8000 -v "$(pwd)/data:/app/data" -v "$(pwd)/config.json:/app/config.json:ro" forecast-tracker
POLL_INTERVAL_MINUTES=1 docker compose up --build
```

Dependencies are managed with `uv`; `uv.lock` is committed so local installs
and Docker builds resolve the same package graph.

Two processes share the `./data` volume:

- **`forecast-tracker`** — the API plus a **scheduler** that fetches forecasts
  and writes raw observations to an event store.
- **`forecast-projector`** — drains the event store into SQL on its own cadence.

How a poll flows through them:

- The scheduler gives each location a **stable phase across the interval** (a
  hash of its coordinates) so ~10k locations produce a steady trickle of
  requests rather than a once-an-hour stampede. It fetches each location about
  every `poll_interval_minutes` (default 60).
- Fetches run through a **bounded worker pool** behind a **global token-bucket
  rate limiter**, so peak concurrency and total requests/second against
  weather.gov are both capped (weather.gov's own limit is undocumented; the
  default budget is conservative). The `/points` → gridpoint mapping is **cached**
  per location (refreshed every `POINTS_REFRESH_HOURS`, default 24h), halving
  request volume.
- Freshness is **best-effort**: at most one in-flight job per location, and a
  location that falls behind is snapped forward to the next interval rather than
  queuing catch-up polls. Per-location cadence resumes across restarts.
- Each fetch (success *or* failure) is appended to the **event store** as a
  gzip-NDJSON record — raw payload, content hash, generation timestamp, grid
  cell, or error metadata. This is the raw firehose, deliberately off SQL, so the
  heavy write load never stalls fetching.
- The **projector** reads sealed event chunks, extracts the next 72 hourly
  temperatures, and folds them into the summary tables (min/max + per-hour
  `poll_count`/`sample_count`) in one transaction per chunk, then archives the
  chunk. Each poll updates the affected hour rows in place rather than appending —
  see [Data model](#data-model). API freshness lags the fetch by ~1–5 minutes.
- Config is reloaded on a timer, so locations can be added or removed on a
  running server. A failed reload — missing file, malformed JSON, or an editor's
  partial save caught mid-write — is logged and the last good config is kept; the
  scheduler picks the file up once it parses cleanly. A bad config never crashes
  the server.
- `GET /forecasts/extremes` returns the min/max temperature recorded for a
  location + UTC date + hour.

See [Operating at ~10k locations](#operating-at-10k-locations) for the request
budget math and the offline audit tool.

## Configuration

`config.json` ships with working defaults so the app runs immediately after
cloning; it is a tracked file, so your edits will show in `git status`. The
usual alternatives (gitignored copy of a sample file, or a layered local
override) keep edits out of git but add setup steps this scope doesn't
justify. The file is reloaded each poll cycle rather than only at startup, so
an invalid config is a warning, not a fatal error — the server keeps serving
the last good config and recovers on the next cycle. Path overridable via
`CONFIG_PATH`:

```json
{
  "poll_interval_minutes": 60,
  "locations": [
    {"lat": "39.7456", "lon": "-97.0892"},
    {"lat": "40.7128", "lon": "-74.0060"}
  ]
}
```

Each entry under `locations` is tracked and queryable independently. The older
single-`location` form is still accepted as a one-element shorthand:

```json
{"location": {"lat": "39.7456", "lon": "-97.0892"}, "poll_interval_minutes": 60}
```

An optional `db_path` key sets the SQLite file path (default `data/forecasts.db`).
Unlike `locations`, `db_path` is read once at startup — a live edit to it is
ignored so the open database isn't swapped out from under the running process.

Environment variable overrides (take precedence over `config.json`):

- `POLL_INTERVAL_MINUTES` — polling interval
- `DB_PATH` — SQLite file path
- `NWS_USER_AGENT_EMAIL` — optional contact email for the weather.gov
  User-Agent header (NWS asks for contact info). Env-only so it isn't
  committed: copy `sample.env` to `.env` (gitignored; compose reads it).

Scaling/throughput knobs (config keys or env, sensible defaults shown):

- `NWS_REQUESTS_PER_SECOND` (4) — global cap on requests to weather.gov
- `MAX_OUTSTANDING_NWS_REQUESTS` (32) — bound on concurrent in-flight fetches
- `POINTS_REFRESH_HOURS` (24) — how often the cached `/points` mapping is re-resolved
- `EVENT_DIR` (`data/events`) — event store root; `EVENT_CHUNK_MAX_SECONDS` (60)
  and `EVENT_CHUNK_MAX_RECORDS` (1000) control how chunks are sealed
- `PROJECTOR_INTERVAL_SECONDS` (60) and `PROJECTOR_BATCH_SIZE` (5000) — projector
  cadence and per-pass record budget

## Data model

Raw observations live in the event store (gzip-NDJSON chunks under `EVENT_DIR`);
SQL is a compact **summary projection**, not a per-poll fact store. It holds only
what the query needs, maintained incrementally so it grows with *revisions and
new hours*, not with polls. High-cardinality timestamps are stored as epoch-second
integers; the API still presents canonical ISO UTC.

```
locations             location_id (PK), location_key ('lat,lon'), lat, lon
poll_runs             one row per fetch (ok or error): event_id (unique
                      idempotency key), location_id, source_type, retrieved_at,
                      forecast_generated_at, grid_ref, payload_hash,
                      raw_payload_ref ('<chunk>#<event_id>'), status, error
forecast_generations  one row per distinct provider revision per location:
                      location_id, sample_key, forecast_generated_at,
                      payload_hash, first_run_id
forecast_hour_samples dedupe edge (location_id, target_hour, generation_id) —
                      lets sample_count count distinct revisions per hour
forecast_hour_stats   the /forecasts/extremes answer: (location_id, target_hour,
                      unit) -> poll_count, sample_count, highest, lowest
location_grid_cache   cached /points mapping: location_key, hourly_url,
                      grid_ref, resolved_at
```

Why this shape: at 10k locations × hourly polling × 72 forecast hours, a
row-per-(poll, hour) table is ~**17.3M rows/day**, mostly duplicates of an
unchanged forecast. Instead, `forecast_hour_stats` keeps a single row per
(location, target_hour) and updates it in place — `poll_count` rises every poll,
`sample_count` only when a *new* generation covers that hour, and `highest`/
`lowest` are maintained incrementally. So the stats table is bounded by
`locations × tracked hours` regardless of poll frequency. Per-hour temperatures,
`period_start`, and `lead_time_hours` are **not** in SQL — they live in the
archived event chunk (`raw_payload_ref`) and can be reprojected on demand. Failed
polls are `status='error'` rows with no stats, forming a failure ledger.

The schema is versioned (`PRAGMA user_version = 2`); `init_db` refuses to touch a
non-empty database at a different version. There is no in-place migration — rebuild
a fresh DB from the event archive with `python -m app.projector --rebuild`
(idempotent via `event_id`).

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
# one row per poll (timestamps are epoch seconds; datetime() renders them)
sqlite3 data/forecasts.db "SELECT run_id, datetime(retrieved_at,'unixepoch'), grid_ref, status FROM poll_runs;"

# the summary the endpoint reads: extremes + counts per hour
sqlite3 data/forecasts.db "SELECT datetime(target_hour,'unixepoch'), unit, poll_count, sample_count, lowest, highest
                           FROM forecast_hour_stats ORDER BY target_hour;"
```

For full per-hour detail (`period_start`, `lead_time_hours`, every temperature),
read the archived event chunks — that is the system of record, not SQL.

Expect `polls` to climb with every fetch while `samples` stays put until NWS
publishes a new forecast generation.

## Assumptions

1. **One or more tracked locations** — config takes a `locations` array; the
   spec's single `location` object is still accepted as a one-element shorthand.
   Each location is polled and queried independently.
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
   unchanged — "no update" is itself an observation. Raw lives in the gzip-NDJSON
   event archive (off SQL); SQL keeps a reference to it.
8. **Lead times can be slightly negative** for the first period (NWS sometimes
   stamps generation a few minutes into it); left unclamped as it reflects the
   provider's output.
9. **SQL is the query/projection store, not the firehose** — the fetch path
   never writes SQL; a separate projector batches events into SQLite (WAL). For a
   local deployment SQLite is fine for projected rows; the production path moves
   projections to Postgres and raw archive to object storage.
10. **Failure handling favors self-healing** — NWS calls retry transient errors
    with randomized exponential backoff ([tenacity](https://tenacity.readthedocs.io/en/latest/));
    a still-failed poll is recorded as an error event and retried after a short
    backoff (then the normal interval). The gridpoint URL is cached and
    re-resolved on a TTL or when a cached URL 404s.
11. **A forecast is for a grid cell, not a point** — weather.gov snaps
    coordinates to a ~2.5 km grid cell, and NWS can reassign cells over time;
    `grid_ref` is recorded on every run so a reassignment shows as a visible
    discontinuity rather than silently splicing two cells' histories.

## Operating at ~10k locations

The scheduler spreads fetches across the interval and the projector keeps the
heavy write load off the fetch path, so the service is designed to track on the
order of 10k locations on one box. The binding constraint is requests/second
against weather.gov (limit undocumented), so audit a config **before** deploying:

```sh
uv run python -m app.config_audit config.json
```

It runs offline (no network) and reports duplicates after normalization, the
request budget, and whether `NWS_REQUESTS_PER_SECOND` can finish one full cadence
(non-zero exit if not). It also separates the two storage numbers: for 10k
locations on a 60-minute interval that is ~705k forecast-hour *observations*/hour
(archived) but only ~10k new SQL *summary* rows/hour — the projection doesn't
multiply per poll. Request rate is ~2.8 req/s, within the default 4 req/s budget.

To drain the event store into SQL by hand (the `forecast-projector` service does
this on a loop), or to rebuild SQL from the archive after a schema change or a
deleted DB:

```sh
uv run python -m app.projector --once      # drain ready chunks and exit
uv run python -m app.projector --loop      # run continuously
uv run python -m app.projector --rebuild   # reproject the whole archive into a fresh DB
```

## Running tests

```sh
uv sync
uv run pytest -q
```

## Nice to have (cut for time)

- **Past-hour finalization** — once a `target_hour` passes, no new forecast can
  land in it, so its summary row is final; it could be frozen and its
  `forecast_hour_samples` edges pruned to bound the live working set further.
  (Reprojecting from the archive is already supported via `--rebuild`.)
- **Production scale-out** — the local pieces map directly to managed infra:
  scheduler → EventBridge/cron + a queue, fetch workers → ECS/Fargate, event
  chunks → S3/object storage, projector → queue/object-triggered workers, SQL
  projection → Postgres/RDS, all Terraform-managed. Cut here; the in-process
  single-box version is what this scope justifies.
- **Dedupe toggle on the endpoint** — only useful if aggregations beyond
  min/max are added.
- **Ground-truth observations and accuracy scoring** — ingest station data as a
  second `source_type`; score forecast error by lead time in a recomputable
  `(run_id, scorer_version)` table.
- **Production retention policy** — explicit retention or rollups if a
  long-running deployment justifies them.
- **Schema migrations** — schema is create-if-not-exists only; delete the old
  database rather than migrating.
