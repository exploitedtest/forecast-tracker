# Forecast Tracker

Tracks how weather.gov hourly temperature forecasts for a single location change over
time, and exposes an API to query the highest and lowest forecast recorded for a
given UTC date and hour.

## How it works

- On startup, and roughly every `poll_interval_minutes` thereafter (default 60),
  the service fetches the hourly forecast for the configured location from the
  weather.gov API. Poll sleeps include +/- 10% jitter so repeated runs do not
  synchronize exactly.
- Each fetch is recorded as a **poll run**: the raw response body (gzip-compressed,
  ~4 KB), a content hash, the provider's forecast generation timestamp
  (`generatedAt`), the grid cell that served the forecast, and a `source_type` tag.
- The next 72 hourly temperature forecasts are extracted into a `forecasts` table,
  each row carrying its **lead time** (hours between forecast generation and the
  target hour). Snapshots are append-only; the same target hour accumulates one row
  per poll, which is what lets us see forecast variation.
- `GET /forecasts/extremes` returns the min/max temperature recorded for a
  location + UTC date + hour.

## Data model

```
poll_runs    one row per fetch: source_type, lat, lon, retrieved_at,
             forecast_generated_at, grid_ref, payload_hash, raw_payload (gzip blob)
forecasts    one row per (run, target hour): run_id, lat, lon, target_hour (UTC),
             period_start (UTC), lead_time_hours, temperature, unit
```

The four timestamps split by whose clock they're on. `poll_runs` describes the
observation event: `retrieved_at` is our clock (when we fetched the snapshot)
and `forecast_generated_at` is the provider's (when NWS computed the forecast).
`forecasts` describes the predicted future, entirely on the provider's hour
grid: `period_start` is the period's exact `startTime` as NWS stated it
(normalized to UTC), and `target_hour` is that value floored to the top of the
hour — the bucket the extremes query groups on. The two differ only for a
partial first period, which NWS trims to start mid-hour.

`lead_time_hours` is `period_start - forecast_generated_at`: a difference of
provider timestamps only, so our polling cadence cannot distort it. The one
exception: if a source omits its generation timestamp, `retrieved_at` is used
as the fallback generation time, letting our clock into lead time for those
rows.

The raw payload is stored verbatim so the derived `forecasts` table can be rebuilt
or extended later (new fields, parsing fixes) without losing history — you can't
re-poll the past.

## Configuration

`config.json` (path overridable via `CONFIG_PATH`):

```json
{
  "location": {
    "lat": "39.7456",
    "lon": "-97.0892"
  },
  "poll_interval_minutes": 60
}
```

An optional `db_path` key sets the SQLite file path (default
`data/forecasts.db`).

Environment variable overrides (take precedence over `config.json`):

- `POLL_INTERVAL_MINUTES` — polling interval
- `DB_PATH` — SQLite file path
- `NWS_USER_AGENT_EMAIL` — contact email included in the weather.gov
  User-Agent header. NWS asks for contact info so they can reach you before
  blocking abusive traffic. Optional; if unset, the UA identifies the app
  without contact info. Kept out of code and `config.json` so it isn't
  committed — copy `sample.env` to `.env` (gitignored; docker compose reads
  it automatically) and fill it in.

## Build and run

Dependencies are managed with `uv`. `pyproject.toml` is the source of truth and
`uv.lock` is committed so local installs and Docker builds resolve the same
package graph.

With Docker Compose (recommended):

```sh
docker compose up --build
```

The API is served on http://localhost:8000. The SQLite database is bind-mounted to
`./data` so it persists across container restarts, the container restarts
automatically unless stopped, a healthcheck polls `/health`, and container logs are
capped at 3 x 10 MB.

Or with plain Docker:

```sh
docker build -t forecast-tracker .
docker run --rm -p 8000:8000 -v "$(pwd)/data:/app/data" forecast-tracker
```

To poll faster while testing:

```sh
POLL_INTERVAL_MINUTES=1 docker compose up --build
```

### Manual verification

Run with a tight interval (above) for a few minutes, then inspect the
bind-mounted database directly — no seed data needed; a few minutes of real
polling produces real payloads, real `generatedAt` stamps, and usually a real
partial first period:

```sh
# one row per poll
sqlite3 data/forecasts.db "SELECT run_id, retrieved_at, forecast_generated_at, grid_ref FROM poll_runs;"

# partial first periods: provider's exact start vs. the floored bucket hour
sqlite3 data/forecasts.db "SELECT run_id, target_hour, period_start, lead_time_hours, temperature
                           FROM forecasts WHERE period_start != target_hour;"

# pick an hour several polls covered, then query the API
curl "http://localhost:8000/forecasts/extremes?lat=39.7456&lon=-97.0892&date=$(date -u +%F)&hour=20"
```

With one-minute polling, expect `polls` to climb with every fetch while
`samples` stays put until NWS actually publishes a new forecast generation —
a live demonstration of the two counts.

### Storage footprint

At the default hourly interval, one location stores 24 poll runs/day: ~100 KB/day of
compressed raw payloads plus ~1,700 small forecast rows/day. Snapshots are
retained indefinitely for auditability and implementation simplicity; at this
scale the storage curve is tiny enough that cleanup would add more machinery
than value. A week of data is under 1 MB, and a month is only a few MB.

## Querying

```sh
curl "http://localhost:8000/forecasts/extremes?lat=39.7456&lon=-97.0892&date=2026-06-10&hour=18"
```

Response:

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
can't skew min/max — there's no need to deduplicate for the extremes themselves.
The two counts are reported because their ratio is the provider's effective
update cadence, which is free to expose. A non-matching lat/lon returns 400;
a matching location with no recorded data for the date/hour returns 404.
A health check is available at `GET /health`.

## Running tests

```sh
uv sync
uv run pytest -q
```

Dependency maintenance:

```sh
uv add package-name
uv add --dev package-name
uv lock
```

The Docker image installs production dependencies only with
`uv sync --locked --no-dev --no-install-project`, so dev tools such as `pytest`
are not present in the runtime image.

## A note on grid-based forecasts

A weather.gov forecast for a lat/lon is not really a forecast for that point: the
`/points` endpoint snaps coordinates to a cell in a ~2.5 km grid owned by one
Weather Forecast Office, and the forecast describes that cell — a smoothed, areal
value whose representativeness depends on what's inside the cell (flat prairie
vs. 800 m of relief vs. half land / half ocean). Two points 100 m apart can
straddle a cell boundary and get different forecasts; two points 2 km apart can
get identical ones. Grid assignments can also be revised by NWS over time, which
is why `grid_ref` is recorded on every poll run: a reassignment shows up as a
visible discontinuity in the data to segment on, rather than silently splicing
two cells' histories into one series. Scoring per-observation confidence from
this metadata is sketched under future work below.

## Assumptions

1. **Single tracked location.** The configuration in the spec uses a single
   `location` object rather than a list, so the service tracks one
   latitude/longitude pair.
2. **The query endpoint only serves recorded data.** It does not fetch from
   weather.gov on demand.
3. **Coordinate matching.** Coordinates are parsed and rounded to 4 decimal places
   (weather.gov's own precision) at every boundary — config load, storage, query —
   so comparisons are consistent.
4. **Hours are UTC.** weather.gov returns period start times with a local UTC
   offset; these are normalized to UTC at write. Each row stores both the
   provider's exact `period_start` and a `target_hour` floored to the top of
   the containing hour, which is the bucket the extremes query groups on.
   Flooring (not rounding) is deliberate: periods are intervals, so a period
   starting mid-hour belongs to the hour that contains it — rounding would
   file the tail of one hour under the next, mixing two intervals in one
   bucket. The first period of a fetch can start mid-hour; such partial
   periods are identifiable as `period_start != target_hour`. The query
   endpoint's `date` and `hour` are interpreted as UTC, per the spec.
5. **Temperature units.** Stored and echoed, not converted; min/max aggregation
   assumes a consistent unit per location.
6. **"Next 72 hours" = first 72 hourly periods** returned by the forecast
   endpoint (weather.gov returns ~156).
7. **Append-only, raw-first.** Every poll stores the full raw payload plus
   derived rows even if the provider hasn't updated — "no update" is itself an
   observation. Rows are retained indefinitely for this challenge because
   storage is cheap at this scale and auditability is more useful than a tiny
   cleanup feature.
8. **Lead times can be slightly negative** for the first period: NWS sometimes
   generates a forecast a few minutes into the hour it starts with. Left as-is
   rather than clamped, since it reflects how the provider stamps its output.
   Lead time is measured from generation time to the exact `period_start`,
   not the floored bucket hour, so it is unaffected by bucketing.
9. **SQLite, accessed synchronously.** Writes are small and reads are indexed
   aggregates; WAL mode keeps the poller and API from contending.
10. **Failure handling favors self-healing.** NWS calls retry transient transport
    errors, rate limits, and server errors with randomized exponential backoff.
    If a poll still fails, it logs and retries on the next jittered interval. The
    gridpoint URL is resolved on each poll.
11. **Retry implementation.** Tenacity was chosen after checking the official
    docs: it supports async retrying, stop conditions, exponential waits, random
    exponential jitter, and retrying coroutine-based code, which fits this
    service better than hand-rolling a tiny retry contraption with a fake
    mustache. Source: [Tenacity documentation](https://tenacity.readthedocs.io/en/latest/).

## Nice to have (cut for time)

- **Backfill script** — the payoff of storing raw payloads: a small
  `python -m app.backfill` that truncates and re-derives the `forecasts` table
  from blobs when the parser or schema changes. The data model supports it; the
  script itself was cut.
- **Multiple locations** — a `locations` table with surrogate keys (ending the
  float-equality matching), config accepting a list, one poll task per location.
- **Dedupe toggle on the endpoint** — min/max are invariant under deduplication,
  so it's only useful if other aggregations (mean, variance of revisions) are
  added.
- **Ground-truth observations and accuracy scoring** — ingest station
  observations as a second `source_type`, then score forecast error by lead
  time, revision churn, and bias. Confidence scores would live in a separate
  table keyed by `(run_id, scorer_version)` so they stay recomputable from raw
  payloads as the scorer improves.
- **Production retention policy** — a long-running deployment could add explicit
  retention or rollups if storage, privacy, or operational requirements justify
  it. The challenge version keeps all snapshots so the history stays simple and
  auditable.
- **Schema migrations** — schema is create-if-not-exists only; delete
  `data/forecasts.db` from a previous version rather than migrating.
