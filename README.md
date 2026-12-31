# RiskCoin

[![CI](https://github.com/anthony6605/Risk-Crypto-Currency-Detected-/actions/workflows/ci.yml/badge.svg)](https://github.com/anthony6605/Risk-Crypto-Currency-Detected-/actions/workflows/ci.yml)

Crypto risk monitoring for the top 100 coins: CoinGecko prices are polled every 10 minutes and sent through Kafka into PostgreSQL, where each coin gets a volatility and drawdown based risk score every 5 minutes, shown on a Streamlit dashboard.

It is **micro-batch, not real-time**: CoinGecko is a REST API that has to be polled, so a new price arrives every
10 minutes. One page on how it fits together: [docs/architecture.md](docs/architecture.md).

![Trader watchlist tab](docs/dashboard-trader-watchlist.png)

*The Trader watchlist tab, shown with generated sample data.*

## RiskCoin for crypto traders

Traders hold many coins and can't watch every chart. RiskCoin scores the top 100 coins every 5 minutes and
points out the ones getting riskier, so a trader can resize or exit a position before a drawdown.

- **Watchlist.** Every scored coin with its risk level, its rank, and how its risk changed in 24 hours and 7
  days.
- **Explained risk.** Each score comes with its main driver: where the coin stands out most vs other coins
  (large swings, a sharp drop, or a big price move).
- **Alerts.** One email when coins jump to HIGH or EXTREME risk, and a daily digest.

| A trader asks... | Answered by |
|---|---|
| Which coins are riskiest right now? | `mart_trader_watchlist`: `risk_rank`, `risk_level` |
| Why is this coin risky: big swings, a sharp drop, or a big move? | `main_driver` |
| Which coins got riskier since yesterday? Since last week? | `risk_change_24h`, `risk_change_7d`, `level_trend_24h` |
| Are big coins safer than small coins today? | semantic layer: `avg_risk_score` by `market_cap_tier` |
| How has this coin's risk moved over the past week? | `fct_coin_risk_hourly`, API `/coins/{symbol}/history` |
| Tell me when something important changes. | email alerts and the daily digest |

Risk scores rank coins against each other and are not financial advice.

## Architecture

The core, which `make up` starts:

```mermaid
flowchart LR
    subgraph Stream[Stream, every 10 minutes]
        CGM[CoinGecko<br/>coins/markets] --> P[producer.py]
        P --> KA[(Kafka<br/>crypto.prices.avro)]
        P --> KJ[(Kafka<br/>crypto.prices.raw<br/>JSON)]
        SR[Schema Registry] -.-> KA
        KA --> C[consumer.py<br/>validate + de-duplicate]
        C -- invalid --> DLQ[(Kafka<br/>crypto.prices.dlq)]
        C --> BR[Bronze Parquet<br/>data/bronze/stream]
        C --> LP[(live_prices)]
        C --> BARS[(price_bars_1m)]
    end

    subgraph Batch[Batch, run by Dagster]
        CGH[CoinGecko<br/>market_chart/range] --> H[load_history.py<br/>daily] --> SIL[Silver<br/>hourly history]
        SIL --> FG[fill_bar_gaps.py<br/>every 3 hours]
        CGH -- last 24 hours --> FG
        CGC[CoinGecko<br/>top 1,000] --> CAT[refresh_coin_catalog.py<br/>daily] --> CC[(coin_catalog)]
    end
    FG -- missing bars only --> BARS

    BARS --> R[compute_live_risk.py<br/>every 5 minutes]
    R --> LR[(live_risk)]
    R --> LRH[(live_risk_history<br/>30 days)]

    subgraph Warehouse[dbt, hourly]
        FR[(fct_coin_risk_hourly)] --> W[(mart_trader_watchlist)]
        FR --> SEM[Semantic layer<br/>MetricFlow]
    end
    LRH --> FR
    LR --> W
    CC --> W

    W --> D[Streamlit dashboard]
    LR --> D
    LP --> D
    W --> REST[FastAPI]
    FR --> REST
    W --> DIG[Daily digest email]
    LR --> AL[Risk alert email<br/>every 15 minutes]
```

Every risk score comes from one place, `src/risk/live_features.py`. The batch never scores risk: it only loads
history, which fills holes in the stream.

The core is 11 Docker Compose services: PostgreSQL 18, Kafka 3.8 (KRaft, no ZooKeeper), Confluent Schema
Registry, `kafka-init` and `schema-init` (one-off setup), the producer, the consumer, the live risk job, Dagster
(which schedules dbt, the emails and the batch jobs), the API and the dashboard.

The extras are optional. Their code stays in the project, but they only start when asked for:

| Extra | Services | Start with | What it adds |
|---|---|---|---|
| Monitoring | `prometheus`, `grafana` | `make up-monitoring` | Producer and consumer metrics, 6 alert rules, a Grafana stream dashboard |
| Lakehouse | `lake`, `lake-init` | `make up-lake` | An S3-compatible store (RustFS). The Dagster job `hourly_lake` copies finished hours of Bronze into the Iceberg table `bronze.price_events` |
| Spark | `spark-bars` | `make up-spark` | A Spark Structured Streaming shadow job that builds the same bars from the JSON topic into `price_bars_1m_spark` |

`make up-all` starts every extra. On the AWS server (`docker-compose.aws.yml`), monitoring always runs and Amazon S3
replaces the local lake.

## Quickstart

Requirements: Docker Desktop and a free [CoinGecko Demo API key](https://www.coingecko.com/en/api).

```bash
git clone https://github.com/anthony6605/Risk-Crypto-Currency-Detected-.git
cd Risk-Crypto-Currency-Detected-
cp .env.example .env        # add your CoinGecko key and a database password
make up                     # the core; make up-all adds monitoring, the lakehouse and Spark
```

Open http://localhost:8501. The producer polls as soon as it starts, so prices appear within a minute.
Risk scores need 60 prices in the last 24 hours, which is about 10 hours of polling. To get them right away,
fill in the past from CoinGecko's history (about 5 minutes for 100 coins):

```bash
make fill-gaps
```

To load 30 days of hourly CoinGecko history for the top 100 coins (used to fill gaps older than a day):

```bash
make backfill               # rebuilds and runs the batch service: python -m src.jobs.load_history
```

**Trader watchlist.** The watchlist, the API and the digest read tables built by dbt. Build them once by hand,
then turn on the schedules in Dagster (http://localhost:3000), which start switched off:

```bash
make dbt-setup       # once: installs dbt and MetricFlow in .venv-dbt
make dbt-build       # builds and tests the tables
make mf-validate     # checks the semantic layer
```

Run the first `make dbt-build` after prices have arrived. The 24-hour and 7-day changes appear once there is
that much score history.

**Email alerts (optional).** Fill in the `SMTP_*` and `ALERT_EMAIL_*` values in `.env` (Gmail needs an app
password), then run `make up` again. Without them, emails are printed instead of sent. To run
each one once:

```bash
make alerts          # coins that rose to HIGH or EXTREME since the last run
make digest          # the daily summary
```

The alert level, the cooldown and the digest size are in `config/alerts.yaml`.

Other useful commands (see `Makefile`): `make logs`, `make psql`, `make test`, `make down` (stops the extras too).

| Service | Address |
|---------|---------|
| Dashboard | http://localhost:8501 |
| API docs | http://localhost:8010/docs |
| PostgreSQL | `localhost:5433`, user and database from `POSTGRESQL_*` in `.env` |
| Dagster | http://localhost:3000 |
| Kafka | `localhost:9092` |
| Schema Registry | http://localhost:8081 |
| Grafana (monitoring) | http://localhost:3001 |
| Prometheus (monitoring) | http://localhost:9090 |
| Lake console (lakehouse) | http://localhost:9001/rustfs/console/ |
| Spark UI (spark) | http://localhost:4040 |

Programs run on your Mac use `.env` as it is (`localhost:5433`); inside Docker, `docker-compose.yml`
points them at `postgres:5432` and `kafka:29092` instead.

**CoinGecko API budget.** The free Demo plan allows about 10,000 calls a month (30 a minute). Polling uses
about 4,300 (one call returns all 100 coins), the daily batch about 3,100 (one call per coin) and the coin
catalog about 120. Filling gaps is capped at 2,000, so together they are close to the limit. To save calls, raise
`poll_interval_seconds` in `config/stream.yaml` or lower `top_n.size` in `config/coins.yaml`.

## Features

**Micro-batch ingestion through Kafka.** Every 10 minutes the producer makes one `/coins/markets` request
for the top 100 coins by market cap, leaving out 35 pegged and wrapped assets (stablecoins, tokenized gold,
wrapped and staked coins; see `config/coins.yaml`). It publishes one event per coin, keyed by symbol so
each coin's events stay in order on one partition, to a JSON topic and an Avro topic. It skips coins that
CoinGecko hasn't updated since the last poll, and when two coins share a symbol the bigger one wins.
Idempotent, `acks=all` delivery; a failed poll is retried at the next interval.

**Avro and Schema Registry.** Events follow an Avro schema (`schemas/price_event.avsc`) registered in
Confluent Schema Registry with BACKWARD compatibility. A one-off `schema-init` container registers it
after a compatibility check, and the producer can't register schemas itself (`auto.register.schemas` is
off). The consumer reads the Avro topic; switching back to JSON is one setting (`EVENT_FORMAT`).

**Reliable processing.** The consumer commits Kafka offsets only after the Bronze Parquet and PostgreSQL
writes succeed (at-least-once), so after a crash some events are processed twice. The PostgreSQL writes are
idempotent: latest-price upserts ignore older events, and 1-minute OHLC bars merge with min/max/earliest/latest
rules. Bronze is not: a replayed batch writes a second Parquet file. Its duplicates are removed by `event_id`
when Bronze is read (by the bar builder and the Iceberg loader).

**Data quality.** Every event is validated: required fields and types, schema version, positive price,
non-negative volume, price within its 24 h range (1% tolerance), and UTC times. CoinGecko's price time may be
at most an hour older, and 60 seconds newer, than the time the producer fetched it (`ingested_at`). The check
doesn't use the consumer's clock, so an event that waited in Kafka during an outage is still accepted, and a
replay gives the same answer. Invalid messages, including Avro that can't be decoded, go to a
dead-letter topic with the reason and source offset in headers. Each flush writes an audit row with
consumed, loaded and rejected counts.

**Live risk scoring.** Every 5 minutes, for each coin with at least 60 price updates in the last 24 hours:
prices are put on a 1-minute grid (a minute without an update keeps the last price), then 1 h and 24 h
annualised volatility, the 24 h return and the maximum drawdown are combined into a 0-100
percentile-based score and a LOW / MEDIUM / HIGH / EXTREME level.

**Risk drivers and history.** Each score records its main driver: the component where the coin ranks highest
against the other coins, with ties going to the heavier component. Every run also appends its scores to
`live_risk_history` (30 days kept), and dbt rolls them up into one row per coin and hour that is kept forever.

**Trader watchlist.** The dbt model `mart_trader_watchlist` has one row per scored coin: current risk, rank,
main driver, market-cap tier, and the change against the score from 24 hours and 7 days ago. If the stream
was paused at that time, the change is left empty instead of comparing with an older score.

**Semantic layer.** Ten business metrics are defined once in MetricFlow, so every query uses the same
definition. See [Metrics](#metrics-semantic-layer).

**Email alerts and digest.** Every 15 minutes, coins that rose to HIGH or EXTREME go out in one email. A coin
isn't repeated within 6 hours unless it climbs higher, and an alert that fails to send is retried. The daily
digest lists the riskiest coins and the biggest 24 h movers.

**Read-only API.** FastAPI serves the watchlist, single coins, hourly risk history and movers, with
documentation at http://localhost:8010/docs. It has no login, so keep it on a trusted network.

**Power BI.** [docs/powerbi.md](docs/powerbi.md) explains how to build a report on the same tables.

**Spark shadow job (extra).** Spark Structured Streaming builds the same 1-minute bars from the JSON topic into
its own table, `price_bars_1m_spark`: a 2-minute watermark, de-duplication on `event_id` within the
watermark, upserts from `foreachBatch`, and a checkpoint that survives restarts. Because both pipelines
read the same events, their bars can be compared row by row.

**Incremental batch history.** CoinGecko history loads use per-coin watermarks and the
`market_chart/range` endpoint, so each run fetches only new data; Silver merges de-duplicate so reruns
are safe. The coin universe is configurable (`config/coins.yaml`) and requests are throttled for the free
API tier. Dagster owns the daily load (the `history_backfill` schedule, 04:05 UTC). `scripts/run_pipeline.sh`
runs the same load by hand when Dagster is down; it runs at most once a day unless you pass `--force`.

**Batch repairs the stream.** `fill_bar_gaps.py` finds holes in the 1-minute bars (the laptop slept, the
consumer was down, a coin is new) and fills them: 5-minute CoinGecko prices for the last 24 hours, and the hourly
Silver history for 1 to 6 days ago. It never changes an existing bar, marks its own with `source = 'backfill'`,
and stops at a monthly call budget (`config/stream.yaml`). It only fills time before a coin's newest bar, so a
stream that is down still looks down to the freshness checks. Missed risk scores are not made up afterwards.

**Iceberg lakehouse (extra).** The Dagster job `hourly_lake` copies each finished hour of stream Bronze into
the Iceberg table `bronze.price_events` on S3: the local RustFS store (`make up-lake`) or Amazon S3 on AWS.

**Monitoring (extra).** The producer and consumer serve Prometheus metrics (polls, events, rejections, flush
time). Prometheus evaluates 6 alert rules in `monitoring/prometheus/alerts.yml`, and Grafana shows a stream
dashboard. The trader-facing pipeline health is on the Streamlit dashboard and doesn't need either.

**Coin catalog.** A daily job reads the top 1,000 coins and maps each symbol to its CoinGecko id, name and
market cap, resolving symbol collisions by market cap, with manual overrides in
`config/symbol_overrides.yaml`.

**Dashboard.** Streamlit, refreshed every 60 seconds: the trader watchlist, a ranked live risk table with filters, a 24 h price
chart and risk features per coin, pipeline health (data freshness, rejected events, stream throughput,
job runs). The health banner turns red when prices or live risk are stale, when a run failed in the last hour, or
when the dbt tables are more than 2 hours behind the newest bar (so it works when Dagster is down).

## By the numbers

| Metric | Value |
|--------|-------|
| Coins tracked | 100 (top 100 by market cap, minus 35 pegged and wrapped assets) |
| Price events per day | up to 14,400 (100 coins × 144 polls) |
| Average consumer flush time | 0.06 s (347 flushes, Dec 22 to 25, 2026) |
| Symbols in the coin catalog | 997 (Dec 25, 2026) |
| Coins with hourly history (batch) | 102 (Dec 25, 2026) |
| CoinGecko calls per month | about 7,500 of the free plan's 10,000, plus up to 2,000 to fill gaps |
| Automated tests | 134 (110 unit, 17 PostgreSQL integration, 7 Dagster) |
| dbt | 13 models, 1 snapshot, 33 tests |
| Semantic layer metrics | 10 |
| Docker Compose services | 11 core, plus 5 optional extras |

## Tech stack

Python 3.12 · Kafka 3.8 (KRaft) · Confluent Schema Registry · Avro · Spark 4.0 Structured Streaming ·
PostgreSQL 18 · dbt · dbt MetricFlow · Dagster · FastAPI · SMTP email · SQLAlchemy · pandas · PyArrow / Parquet · confluent-kafka · Streamlit · Docker Compose ·
pytest · Ruff · GitHub Actions. Extras: Apache Iceberg (PyIceberg) on RustFS or Amazon S3 · Prometheus · Grafana.
The AWS server is described in Terraform (`infra/`).

## Project structure

```
config/
  coins.yaml                coin universe (top 100 and exclusions)
  stream.yaml               poll interval and Kafka topics
  symbol_overrides.yaml     manual symbol -> CoinGecko id fixes
  alerts.yaml               alert level, cooldown and digest size
schemas/price_event.avsc    Avro schema for price events
src/
  config/                   reads the YAML files and .env
  ingestion/coingecko.py    CoinGecko API client
  streaming/
    producer.py             CoinGecko -> Kafka (JSON + Avro)
    consumer.py             Kafka -> Bronze + PostgreSQL (+ DLQ)
    validation.py           data quality rules
    bars.py                 1-minute OHLC bars
    avro_codec.py           Avro encoding with Schema Registry
    register_schema.py      registers the schema after a compatibility check
    spark_bars.py           Spark Structured Streaming shadow job
  risk/live_features.py     volatility, drawdown, risk score, main driver
  alerts/                   alert rules, email text and SMTP sender
  jobs/
    compute_live_risk.py    every 5 minutes
    load_history.py         daily, CoinGecko hourly history into Silver
    fill_bar_gaps.py        every 3 hours, repairs the bars from history
    refresh_coin_catalog.py daily
    risk_alerts.py          every 15 minutes
    daily_digest.py         daily
    load_bronze_to_iceberg.py  hourly, Bronze into Iceberg (extra)
  history/                  past prices: watermark windows, cleaning, checks, Silver files, gap finding
  database/                 schema, control tables (watermarks, audit)
  lakehouse/                Iceberg catalog and table (extra)
  monitoring/metrics.py     Prometheus metrics for the producer and consumer
app/
  dashboard.py              Streamlit dashboard
  api.py, api_queries.py    read-only FastAPI service
transform/                  dbt models, tests and the MetricFlow semantic layer
orchestration/              Dagster assets, jobs and schedules
monitoring/                 Prometheus and Grafana settings (extra)
infra/                      Terraform for the AWS server
docs/                       architecture, design decisions, Power BI
scripts/                    operational tools (below)
tests/                      unit, PostgreSQL integration and Dagster tests
```

Operational tools in `scripts/`:

- `check_stream.py` reads the JSON topic and checks ordering, partitioning and duplicate events.
- `inspect_dlq.py` counts dead-letter messages by reason, with an example of each.
- `kafka_smoke_test.py` does a produce/consume round trip on its own `crypto.smoke_test` topic.
- `rebuild_bars.py` rebuilds a day's 1-minute bars from Bronze Parquet.
- `validate_coins.py` checks the CoinGecko ids in `config/coins.yaml`.
- `run_pipeline.sh` runs the history load by hand when Dagster is down (once a day, with a lock and a database check).

## Data model

| Table | Grain | Written by |
|-------|-------|------------|
| `live_prices` | one row per coin, latest price | consumer |
| `price_bars_1m` | one row per coin per minute with an update (8 days kept); `source` is `stream` or `backfill` | consumer, `fill_bar_gaps.py` |
| `price_bars_1m_spark` | the same bars, built by Spark | Spark job (extra) |
| `live_risk` | one row per scored coin | live risk job |
| `live_risk_history` | one row per scored coin per run (30 days kept) | live risk job |
| `marts.fct_coin_risk_hourly` | one row per coin per hour (kept forever) | dbt |
| `marts.mart_trader_watchlist` | one row per scored coin, with 24 h and 7 d changes | dbt |
| `marts.fct_price_hourly`, `fct_coin_daily`, `dim_coin` | hourly and daily prices per coin; one row per coin with its tier | dbt |
| `risk_alert_state` | one row per coin, its level at the last alert run | risk alert job |
| `risk_alert_log` | one row per alerted coin or digest | risk alert and digest jobs |
| `coin_catalog` | one row per symbol | coin catalog job |
| `pipeline_watermarks` | one row per pipeline and coin | `load_history.py`, Iceberg loader |
| `pipeline_audit` | one row per run, coin or stream flush | every job |
| view `live_prices_enriched` | live prices joined to the catalog | |
| Iceberg `bronze.price_events` | one row per price event | Iceberg loader (extra) |

## Metrics (semantic layer)

Business metrics are defined once, in `transform/models/semantic/_semantic_models.yml`, and queried with
MetricFlow:

| Metric | Definition | Grain |
|---|---|---|
| `avg_risk_score` | average 0-100 risk score | coin, hour |
| `max_risk_score` | highest risk score | coin, hour |
| `coins_scored` | number of different coins with a score | coin, hour |
| `high_risk_coins` | number of different coins at HIGH or EXTREME | coin, hour |
| `high_risk_share` | `high_risk_coins` / `coins_scored` | coin, hour |
| `avg_vol_24h` | average 24 h volatility, annualized | coin, hour |
| `avg_max_drawdown_24h` | average 24 h maximum drawdown | coin, hour |
| `avg_risk_score_change_24h` | `avg_risk_score` minus its value one day earlier | coin, hour |
| `avg_realized_vol` | average daily realized volatility, annualized | coin, day |
| `avg_daily_return` | average daily return | coin, day |

All of them can be grouped by time, coin name and market-cap tier; the hourly ones also by risk level and main
driver. Without a time filter they cover the whole history. Examples (they need `make dbt-setup` and one
`make dbt-build` first):

```bash
make mf ARGS="--metrics avg_risk_score,high_risk_coins --group-by coin__market_cap_tier"
make mf ARGS="--metrics avg_risk_score,avg_risk_score_change_24h --group-by metric_time__day --order -metric_time__day --limit 7"
```

`make mf` runs `mf query` in `transform/` with the dbt virtualenv and the settings from `.env`. Metrics with
an `offset_window` (`avg_risk_score_change_24h`) must be grouped by `metric_time`, not `risk_hour`.

## Design decisions

- **CoinGecko as the only source.** One `/coins/markets` call returns all 100 coins, so polling every 10
  minutes fits the free plan next to the daily batch, and CoinGecko refreshes these prices only about
  once a minute anyway. Exchange WebSockets push every second for free, but Binance.com blocks US users
  and Binance.US had too few active pairs, so this project trades latency for one reliable source.
- **Micro-batches, not real-time.** Each poll produces one event per coin, so the 1-minute bars are
  sparse. The risk features put prices on a 1-minute grid first; otherwise a 10-minute move would count
  as a 1-minute move and every coin would look far more volatile than it is.
- **Kafka, though this volume doesn't need it.** Up to 14,400 events a day is one 100-row insert every 10
  minutes; the producer could write straight to PostgreSQL. Kafka is here for what it adds: ingestion is
  separate from storage (the producer keeps collecting while the consumer or database is down), 24 hours of
  retention allows replay, and a faster source, such as an exchange WebSocket, could replace the poller without
  changing anything after Kafka.
- **At-least-once instead of exactly-once.** Simpler than Kafka transactions. The PostgreSQL writes are
  idempotent, which integration tests prove by replaying batches. Bronze files aren't, so readers drop duplicates
  by `event_id`.
- **Core and extras.** `make up` starts only what the product needs. Monitoring, the lakehouse and Spark are
  Compose profiles: kept, tested and one command away, but not running by default.
- **Coin as the Kafka key.** Guarantees per-coin ordering while allowing parallel consumers across 6
  partitions.
- **Avro migration by dual-writing.** The producer writes both topics, so the consumer moved to Avro with
  one setting and can move back the same way. BACKWARD compatibility means a new schema can always read
  old events.
- **Spark as a shadow job.** It runs next to the Python consumer on the same events but writes to its own
  table, so it can be checked against the existing bars before anything depends on it.
- **Pure functions for business logic.** Bars, validation, risk features and the dashboard's health rules
  have no I/O, so they're unit tested in isolation; jobs only handle reading and writing.
- **One risk formula.** Every risk score comes from the stream (`src/risk/live_features.py`). The batch used
  to score coins too, with a different formula, so a coin could be HIGH in one tab and LOW in another. Now
  the batch only loads history, which fills gaps in the stream. The trade-off: the batch score also used a
  7-day drawdown and trading volume, and the live score has neither.
- **Relative risk score.** Percentile ranks across coins need no hand-tuned thresholds and are easy to
  explain; the trade-off is that the score says "riskier than the rest of the market", not an absolute level.

## Testing

```bash
python3 -m venv venv
venv/bin/pip install -r requirements.txt -r requirements-dev.txt
make test       # unit tests
make test-db    # PostgreSQL integration tests in a throwaway container
make test-dagster  # Dagster definitions and job selections, in the Docker image
make lint
```

CI runs lint, unit tests, integration tests against a PostgreSQL service container, a dbt build with
semantic layer validation, and a Docker build with the Dagster tests, on every push to `main` and on every
pull request.

## Limitations and next steps

- Prices update every 10 minutes, the free API's practical limit, so "live" means minutes, not seconds,
  and a new coin gets its first risk score after the next gap fill (every 3 hours).
- On a laptop the stream pauses while the computer sleeps. After it wakes, Docker's clock can lag for a
  few minutes, so the first poll is rejected as `event_time_in_future` and lands in the dead-letter topic.
- Single Kafka broker with replication factor 1; production would use 3 brokers.
- Bronze is written to local disk first; only the lakehouse extra copies it to S3 (Iceberg).
- Pipeline health checks are on the dashboard but don't send alerts yet; the emails are about coin risk only.
- Risk scores are relative (riskier than the rest of the market), not absolute, and not financial advice.
- The semantic layer is queried with the MetricFlow CLI; serving it to BI tools over an API needs dbt Cloud or
  a tool like Cube.
- One data source; a second one (an exchange API) would allow cross-checking prices.
