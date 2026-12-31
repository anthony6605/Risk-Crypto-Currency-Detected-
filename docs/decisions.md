# Design decisions

One entry per change in the rebuild: the problem, what we chose, and what we gave up.

**In short:** there is now one path to a risk score. Prices go from CoinGecko through Kafka into `price_bars_1m`, and
one formula (`src/risk/live_features.py`) scores them. The batch only loads history, which fills holes in the
stream. Each folder has one job, `make up` starts only the 11 services the product needs, and the README and
[architecture.md](architecture.md) describe what the code does.

| # | Change | Commit |
|---|---|---|
| 1 | Batch fills the gaps in the stream | `2c151366` |
| 2 | Late events are no longer rejected | `aad9b811` |
| 3 | One risk formula | `12ad8745` |
| 4 | Folders that match the pipeline | `74afc1e9` |
| 5 | Core services and optional extras | `93476b7a` |
| 6 | README and one architecture page | `b6317e13` |
| 7 | `make backfill` rebuilds its image | `a8bd3344` |
| 8 | Dagster restarts itself; the dashboard warns when dbt falls behind | this commit |

## 1. Batch fills the gaps in the stream

- **Problem:** `price_bars_1m` only has prices from while the stream was running. A sleeping laptop leaves holes,
  and a new coin waits about 10 hours for enough prices to be scored.
- **Chose:** `src/jobs/fill_bar_gaps.py`, every 3 hours. It fills holes over 1 hour in the last 24 hours with
  CoinGecko's 5-minute prices, and holes over 90 minutes 1 to 6 days ago with the hourly Silver history.
  Its bars are marked `source = 'backfill'`.
- **Rules:** an existing bar is never changed (`ON CONFLICT DO NOTHING`), only time before a coin's newest bar is
  filled so a dead stream still looks dead, and API calls stop at 2,000 a month (`config/stream.yaml`).
- **Gave up:** up to 2,000 more API calls a month, and the fact that every bar came from the stream. Filled hours
  have fewer prices than streamed ones, and missed risk scores are not made up afterwards.
- **Known limit:** a hole that crosses the 24-hour line is split in two, and each half can be under its limit (90
  and 60 minutes), so it waits for the next run: the hole from Dec 30 09:52 to 12:00 UTC was missed by the Dec 31
  11:17 run and filled from Silver by the 12:50 run.

## 2. Late events are no longer rejected

- **Problem:** `validate_event()` compared `event_time` with the consumer's clock. After a consumer outage of
  more than an hour, good events waiting in Kafka went to the dead-letter topic as `event_time_too_old`, so
  replaying Kafka didn't work.
- **Chose:** compare `event_time` with the event's own `ingested_at`, the time the producer fetched it. Stale
  CoinGecko data is still rejected, an event that only waited in Kafka is accepted, and a replay gives the same
  answer every time, because the check no longer reads the clock.
- **Gave up:** an event's age is now judged by the producer's clock. If that clock is wrong, events are judged
  wrongly, and the consumer no longer notices.

## 3. One risk formula

- **Problem:** the batch (`main.py`) and the stream each scored risk with their own formula, so the same coin
  could be HIGH in one dashboard tab and LOW in another.
- **Chose:** keep only the stream's score (`src/risk/live_features.py`). The batch now only loads hourly history
  into Silver, which `fill_bar_gaps.py` uses. The Gold files, `current_risk` and the "Batch history" tab are gone.
- **Gave up:** the batch score's 7-day drawdown and trading volume; the live score uses neither. The old table is
  left in the database. To remove it after Phase 7: `DROP TABLE IF EXISTS current_risk;`

## 4. Folders that match the pipeline

- **Problem:** after Phase 3, `pipeline/`, `transformation/`, `quality/` and `storage/` held one or two files each,
  all for past prices; settings lived in `config/` next to the YAML; `main.py` sat alone at the root; and the
  producer and consumer each had their own copy of `load_config()`.
- **Chose:** one `src/history/` folder for everything about past prices, `src/config/` for code that reads settings
  (with one `load_config()`), and `src/jobs/load_history.py` beside the other jobs. Dagster calls the job directly
  and fails the run only after every coin was tried. Code was moved, not changed.
- **Gave up:** a quick `git blame` on moved files (use `git log --follow`), and anyone's habit of running
  `python main.py`. The new command is `python -m src.jobs.load_history`.

## 5. Core services and optional extras

- **Problem:** `docker compose up` started 16 services, but the product only needs 11. Monitoring, the local
  lakehouse and the Spark shadow job used memory and made the system look bigger than it is.
- **Chose:** Compose profiles. `make up` starts the core; `make up-monitoring`, `make up-lake` and `make up-spark`
  add `monitoring` (Prometheus, Grafana), `local-lake` (the S3 store for Iceberg) and `spark`; `make up-all` adds
  all three; `make down` stops everything. The AWS server keeps monitoring on with `profiles: !reset []`.
- **Gave up:** dashboards and metrics history aren't there unless you ask for them, and the Dagster job `hourly_lake`
  fails if its schedule is on without the lakehouse. `!reset` needs Docker Compose 2.24.6 or newer.

## 6. README and one architecture page

- **Problem:** the README called the system real-time in places, said every write was idempotent, missed
  monitoring and the lakehouse, and had numbers that were out of date (45 excluded coins instead of 35, 105 tests).
  Its diagram still pointed at `current_risk`.
- **Chose:** a README that says micro-batch, explains what Kafka adds at this volume, separates the core from the
  extras and counts the tests; and `docs/architecture.md`, one page with the core, each component and what breaks
  without it, and the path of one Bitcoin price. Every statement was checked against the code.
- **Gave up:** some numbers (catalog size, flush time) are a snapshot from Dec 25, 2026 and will drift.

## 7. `make backfill` rebuilds its image

- **Problem:** on the first real run after the rebuild, `make backfill` failed with "No module named
  src.jobs.load_history". `batch` is in its own profile, so `make up` never rebuilds it and its image still had
  `main.py`.
- **Chose:** `docker compose run --rm --build batch`, so the image is rebuilt from the current code each time.
- **Gave up:** a few seconds per run while Docker checks the image (layers are cached, so a full rebuild is rare).

## 8. Dagster stopped for 24 hours and nobody noticed

- **What broke:** from Dec 28 10:47 to Dec 29 11:07 UTC no Dagster job ran: no dbt builds, alerts, gap filling,
  stream health check or catalog refresh. The stream and live risk kept working.
- **How we noticed:** by accident, a schedule query on Dec 29 returned `DagsterUserCodeUnreachableError`. The dashboard
  said "Pipeline healthy" the whole time: it checked prices and live risk, not dbt.
- **Cause:** when the Mac sleeps, Docker pauses. `dagster dev` starts its code server with `--heartbeat-timeout 45`,
  so after a sleep the code server shuts itself down (4 times, each within 35 s of a Mac sleep). `dagster dev`
  restarted it 3 times. On Dec 28 the restart began as the Mac slept again, its 180 s startup wait timed out, and the
  exception ended the thread that restarts the code server. `dagster dev`, the web server and the daemon kept
  running, so the container looked healthy and `restart: unless-stopped` never fired. Not memory: `OOMKilled` was
  false and the cgroup counted no OOM kills.
- **Chose:**
  - `scripts/dagster_supervisor.sh` runs `dagster dev` and asks the web server every minute whether the code location
    is loaded (10 s timeout per request, 3 minutes' grace at start). After 5 failures in a row it sends SIGTERM,
    then SIGKILL after 30 s, and exits 1, so Docker restarts the container. SIGTERM from `docker compose stop` is
    passed on.
  - At start, `orchestration/fail_orphaned_runs.py` closes runs a killed container left in progress.
    `max_concurrent_runs` is 1, so one of them would block every other job.
  - `init: true` cleans up the processes `dagster dev` leaves behind.
  - The dashboard turns red when `marts.fct_price_hourly` is more than 2 hours behind the newest bar in
    `price_bars_1m`. It compares with the bars, not the clock, so a stopped stream only gives the price warning.
- **Tested** (throwaway Dagster with test-only jobs, same image and start command):
  - `docker kill` during a 5-minute job: before the fix the dead run stayed STARTED and the next job stayed QUEUED
    for good. After it, the dead run was marked FAILURE at start and the next job succeeded.
  - `kill -STOP` on the code server: the first try showed `dagster dev` ignores SIGTERM while its code server is
    frozen, so the SIGKILL step was added. With it, the container restarted and the code location loaded 372 s after
    the freeze.
  - A missed-tick test (Dagster stopped from 11:19 to 11:51 UTC) ran each 15-minute schedule once, for the latest
    tick, as `max_catchup_runs: 1` intends.
  - Real Mac sleeps, Dec 30–31: the code server died 3 times. Twice `dagster dev` restarted it. Once (Dec 30 20:25
    UTC) it stayed down: the watchdog counted 5 failures, SIGTERM did not stop `dagster dev`, SIGKILL did, and the
    container came back with the location loaded. The sleep stretched the timers, so this took 3.6 hours of wall
    time instead of 6 minutes.
  - The same week the real Dagster, still without the watchdog, broke again 3.5 hours after a rebuild (Dec 29 19:38
    UTC, the same 180 s startup timeout) and was still down 40 hours later. It missed both `history_backfill` runs;
    the cron line still loaded the history.
- **Gave up:** a run in progress when the watchdog fires is marked failed, and recovery takes about 6 minutes. The code
  server still dies after most sleeps; this only makes sure it comes back. Dagster's documented layout (separate
  code server, web server and daemon containers) would remove the cause, but it is 3 services and needs PostgreSQL
  for Dagster's own storage.
