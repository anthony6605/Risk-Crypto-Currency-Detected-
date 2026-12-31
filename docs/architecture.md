# RiskCoin architecture

RiskCoin gives the top 100 coins a risk score every 5 minutes from prices it polls every 10 minutes. There is one
path to a score: prices go through Kafka into `price_bars_1m`, and one formula scores them. The batch only
supplies missing history. This page covers the core that `make up` starts. Monitoring, the Iceberg lakehouse and
Spark are optional extras, described in the README.

```mermaid
flowchart LR
    CG[CoinGecko] -- poll every 10 min --> P[producer]
    P --> K[(Kafka)]
    SR[Schema Registry] -.-> K
    K --> C[consumer]
    C --> BR[Bronze Parquet]
    C --> BARS[(price_bars_1m)]
    CG -- hourly history --> H[load_history] --> SIL[Silver]
    SIL --> FG[fill_bar_gaps]
    CG -- last 24 h --> FG
    FG -- missing minutes only --> BARS
    BARS --> R[live-risk<br/>every 5 min] --> LR[(live_risk<br/>live_risk_history)]
    LR --> DBT[dbt, hourly] --> W[(mart_trader_watchlist)]
    W --> D[dashboard]
    W --> A[API]
    W --> E[digest email]
    LR --> AL[alert email]
    LR --> D
```

## Components

Each line says what the part does, and what breaks without it.

| Component | What it does | Without it |
|---|---|---|
| `postgres` | Stores the bars, scores, catalog, audit rows and the dbt tables | Nothing works |
| `kafka` | Holds price events between the producer and the consumer (24 hours; rejected events 7 days) | The producer can't publish, so no new prices arrive |
| `kafka-init` | Creates the topics (6 partitions, 24 h retention), then exits | The producer and consumer don't start; they wait for it |
| `schema-registry` | Stores the Avro schema and checks new versions for compatibility | Events can't be written or read as Avro, and the consumer reads the Avro topic |
| `schema-init` | Registers `schemas/price_event.avsc` after a compatibility check, then exits | The producer can't register the schema itself, so it can't write Avro |
| `producer` | Polls CoinGecko `/coins/markets` and publishes one event per coin with a new price | No new prices; the freshness check fails after 25 minutes |
| `consumer` | Validates events, writes Bronze, `live_prices` and `price_bars_1m`, then commits | Events wait in Kafka for up to 24 hours and are processed on restart |
| `live-risk` | Scores every coin with 60 or more prices in the last 24 hours | Scores stop changing, and alerts stop |
| `dagster` | Runs dbt, the catalog, the history load, the gap filler and the emails on schedules. A watchdog (`scripts/dagster_supervisor.sh`) restarts the container if the code server stops answering | The dbt tables go stale; no emails, no backfill. The dashboard turns red after 2 hours |
| `api` | Read-only FastAPI on the dbt tables | Only API users lose access |
| `dashboard` | Streamlit: watchlist, live risk, coin detail, pipeline health | No screen; everything else keeps running |
| `load_history.py` (Dagster, daily) | Loads CoinGecko's hourly history into Silver, using watermarks | Holes older than a day can't be filled |
| `fill_bar_gaps.py` (Dagster, every 3 h) | Fills holes in `price_bars_1m` from history, without overwriting any bar | A sleeping laptop leaves holes, and new coins wait about 10 hours for a score |
| `refresh_coin_catalog.py` (Dagster, daily) | Maps each symbol to its CoinGecko id, name and market cap | The watchlist has no coin names or size tiers |
| dbt (Dagster, hourly) | Builds `fct_coin_risk_hourly`, `mart_trader_watchlist` and the other marts | The watchlist, API and digest go stale |

## The path of one Bitcoin price

1. **Poll.** Every 10 minutes `src/streaming/producer.py` makes one `/coins/markets` call for all 100 coins. If
   Bitcoin's `last_updated` hasn't changed since the last poll, it is skipped.
2. **Event.** Otherwise it becomes one event: `event_id` `coingecko:bitcoin:<last_updated in ms>`, `event_time`
   from CoinGecko, and `ingested_at`, the time of the poll. The Kafka key is `btc`, so every Bitcoin event goes to
   the same partition, in order. It is published as JSON to `crypto.prices.raw` and as Avro to `crypto.prices.avro`.
3. **Check.** `src/streaming/consumer.py` reads the Avro topic and runs `validate_event()`
   (`src/streaming/validation.py`). An invalid event goes to `crypto.prices.dlq`, with the reason in its headers.
4. **Store.** Every 30 seconds or 5,000 events, the consumer drops repeated events within the batch, then writes
   it:
   - to Bronze, as `data/bronze/stream/prices/date=…/hour=…/part-….parquet`;
   - to `live_prices`, where an older price never replaces a newer one;
   - to `price_bars_1m`, as one bar per coin and minute, with `source = 'stream'`.

   Only then does it commit the Kafka offsets. A crash before that means the batch is read again, and the
   PostgreSQL writes give the same result.
5. **Score.** Every 5 minutes `src/jobs/compute_live_risk.py` reads the last 24 hours of bars. If Bitcoin has at
   least 60, `src/risk/live_features.py` puts them on a 1-minute grid and computes 1 h and 24 h volatility, the 24 h
   return and the maximum drawdown. It ranks each against the other coins, and combines the ranks into a 0-100
   score, a level and a main driver. The job updates `live_risk` and appends to `live_risk_history`.
6. **Model.** At :10 every hour, dbt keeps Bitcoin's last score of each hour in `fct_coin_risk_hourly`. It then
   builds `mart_trader_watchlist`: the rank, the change since 24 hours and 7 days ago, and the tier from `dim_coin`.
7. **Show.** The dashboard refreshes every 60 seconds and shows Bitcoin in the watchlist (from the mart) and in
   the live risk table (from `live_risk`). `/coins/btc` in the API and the daily digest read the mart. The
   alert job reads `live_risk` every 15 minutes and emails if Bitcoin rose to HIGH or EXTREME.

If the laptop slept, step 4 left a hole. The next run of `src/jobs/fill_bar_gaps.py` adds the missing Bitcoin bars
with `source = 'backfill'`, so the scores in step 5 are based on a full day again.
