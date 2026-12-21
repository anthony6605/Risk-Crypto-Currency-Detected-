# RiskCoin → Trader Product: Implementation Plan

This file is a step-by-step build plan for **Claude Code**. Put it at `docs/TRADER_PRODUCT_PLAN.md` in the
RiskCoin repo, then paste this prompt into Claude Code:

> Read `docs/TRADER_PRODUCT_PLAN.md` and implement it phase by phase on a new branch
> `feature/trader-product` from `dev`. Follow the ground rules. After each phase, run the checks listed for
> that phase, commit with the message given, and give me a short summary before moving on. If anything in
> the plan conflicts with the code, stop and ask me instead of guessing.

---

## 0. Goal and audit

**Product:** RiskCoin is a risk watchlist for **crypto traders**. Traders hold many coins and can't watch
every chart. RiskCoin scores the top 100 coins on risk every 5 minutes. It shows which coins are getting
riskier and why, and emails the trader when a coin jumps to a higher risk level. That lets traders resize
or exit positions before a drawdown.

**Business questions the product must answer:**

| A trader asks… | Answered by (after this plan) |
|---|---|
| Which coins are riskiest right now? | `mart_trader_watchlist.risk_rank`, `risk_level` |
| Why is this coin risky: big swings, a sharp drop, or a big move? | `main_driver` |
| Which coins got riskier since yesterday? Since last week? | `risk_change_24h`, `risk_change_7d`, `level_trend_24h` |
| Are big coins safer than small coins today? | semantic layer: `avg_risk_score` by `market_cap_tier` |
| How has this coin's risk moved over the past week? | `fct_coin_risk_hourly`, API `/coins/{symbol}/history` |
| Tell me when something important changes. | email alerts and the daily digest |

**Audit: what the project already has.** Kafka + Avro + Schema Registry + DLQ, Bronze/Silver/Gold, Iceberg
on S3, a dbt star schema with tests, unit tests and snapshots, Dagster orchestration, Prometheus/Grafana,
Terraform, and CI with 47 tests.

**What's missing for a finished product (this plan builds all of it):**

1. **No risk history.** `live_risk` keeps only the current score (`DELETE_STALE_RISK` removes old rows),
   so "which coins got riskier?" can't be answered.
2. **No explanation of the score.** The score combines four components, but nothing records which one
   drove it.
3. **No trader-facing Gold table.** Nothing combines the current risk, the change vs 24 h and 7 d ago, the
   driver and the market-cap tier.
4. **No semantic layer.** Business metrics aren't defined in one place.
5. **No risk alerts for traders.** Prometheus alerts cover pipeline health only.
6. **No way for other tools to consume the data.** Streamlit is the only consumer: there's no API and no BI
   connection.
7. **No product documentation.** The README explains the engineering, not the user, the questions or the
   metrics.

**Already verified.** All the dbt and semantic layer files in Phase 2 were tested against PostgreSQL 16 with
`dbt-core==1.12.6`, `dbt-postgres==1.11.0` and `dbt-metricflow==0.16.0`:

- `dbt build`: 47 pass, 0 errors, including the new unit test.
- `mf validate-configs`: 0 errors.
- `mf query`: returns correct results.

Use those files exactly as written unless the repo has changed.

---

## Ground rules (follow the repo's existing conventions)

- **Pure functions for business logic, I/O only in jobs.** This matches `src/risk/live_features.py` and
  `src/jobs/`. Every new rule (alert detection, email formatting, dashboard helpers) gets unit tests with no
  database.
- **Every new job writes audit rows** with `start_audit` / `finish_audit` from `src/database/control.py`,
  using its own `pipeline_name`. It also calls `close_abandoned_audits` at startup, like
  `compute_live_risk.py`.
- **Schema changes go in `src/database/schema.py`** as idempotent `CREATE TABLE IF NOT EXISTS` /
  `ALTER TABLE … ADD COLUMN IF NOT EXISTS`, inside the existing advisory-lock transaction.
- **Writes stay idempotent.** Use `ON CONFLICT` and safe reruns.
- **No secrets in code.** New settings go in `.env.example` with placeholder values, and in
  `docker-compose.yml` via the existing `*docker-env` anchor.
- **Pin new packages** to exact versions, like the existing requirements files.
- **Code quality.** Keep `ruff check .` clean, and keep all existing tests passing (`make test`,
  `make test-db`).
- **Comments.** Write short comments that explain *why*, in the same plain style as the existing code.
- **One commit per phase.** Don't touch unrelated code.

---

## Phase 1: Risk drivers and risk history (Python)

**1a. Record the main driver of each score** in `src/risk/live_features.py`. In `score_risk`, keep each
component's weighted contribution and store the largest one's name:

```python
contributions = {
    name: WEIGHTS[name] * values.rank(pct=True) for name, values in components.items()
}
score = sum(contributions.values())
scored["risk_score"] = (score * 100).round(1)
# The component that adds the most to the score: vol_24h, vol_1h, drawdown or abs_return
scored["main_driver"] = pd.DataFrame(contributions).idxmax(axis=1)
```

In the empty-frame branch, also add `scored["main_driver"] = pd.Series(dtype=str)`. Add tests to
`tests/test_live_features.py`:

- A coin with by far the deepest drawdown gets `main_driver == "drawdown"`.
- The values are always one of the four component names.
- An empty input still returns the column.

**1b. Schema changes** in `src/database/schema.py`:

```sql
ALTER TABLE live_risk ADD COLUMN IF NOT EXISTS main_driver VARCHAR(20);

CREATE TABLE IF NOT EXISTS live_risk_history (
    base_asset        VARCHAR(30) NOT NULL,
    coin_id           VARCHAR(100),
    name              VARCHAR(200),
    price             DOUBLE PRECISION,
    return_24h        DOUBLE PRECISION,
    vol_1h            DOUBLE PRECISION,
    vol_24h           DOUBLE PRECISION,
    max_drawdown_24h  DOUBLE PRECISION,
    bars_24h          INTEGER,
    risk_score        DOUBLE PRECISION,
    risk_level        VARCHAR(20),
    main_driver       VARCHAR(20),
    computed_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (base_asset, computed_at)
);
CREATE INDEX IF NOT EXISTS idx_live_risk_history_computed_at ON live_risk_history (computed_at);
```

**1c. Write history** in `src/jobs/compute_live_risk.py`:

- Add `main_driver` to `UPSERT_RISK` (both the column list and the `DO UPDATE SET`).
- In the same `engine.begin()` transaction, insert the same `rows` into `live_risk_history` with
  `ON CONFLICT (base_asset, computed_at) DO NOTHING`.
- Delete history older than `HISTORY_RETENTION_DAYS = 30`. At 100 coins every 5 minutes that's about
  860k rows, which is fine. dbt keeps the hourly rollup forever.
- Add the history row count to the printed message.

**1d. Tests.** Extend `tests/test_db_upserts.py`: running `run_once` twice appends two history snapshots,
and rerunning with the same `computed_at` doesn't duplicate rows.

**1e. Dagster lineage.** In `orchestration/definitions.py`, add `("live_risk_history", "live risk job")`
to `stream_tables`, so the new dbt source shows up in lineage.

**Checks:** `make test`, `make test-db`, `ruff check .`
**Commit:** `Add risk drivers and live risk history`

---

## Phase 2: Gold models and semantic layer (dbt + MetricFlow)

**2a. Modify existing files:**

- `transform/models/staging/_sources.yml`: add this source table after `live_risk`:

  ```yaml
      - name: live_risk_history
        description: Every live risk score, appended every 5 minutes (30 days retained).
        config:
          loaded_at_field: computed_at
          freshness:
            warn_after: {count: 15, period: minute}
            error_after: {count: 60, period: minute}
  ```
- `transform/models/staging/stg_live_risk.sql`: add `main_driver,` after `risk_level,`.
- `requirements-dbt.txt`: add `dbt-metricflow==0.16.0`. It requires `dbt-core>=1.11,<1.13`, so it's
  compatible with the pinned `dbt-core==1.12.6`.
- `Makefile`: add an `mf-validate` target (`mf validate-configs`, run in `transform/` with the dbt venv,
  like the other dbt targets) and an `mf` target that passes arguments through to `mf query`.
- `transform/models/marts/_marts.yml` exposures: add `riskcoin_api` (type `application`, url
  `http://localhost:8010/docs`), `risk_email_alerts` (type `application`) and `powerbi_watchlist` (type
  `dashboard`). All three depend on `ref('mart_trader_watchlist')`; the API also depends on
  `ref('fct_coin_risk_hourly')`. Add `mart_trader_watchlist` to the existing Streamlit exposure.

**2b. Add these new files exactly** (all verified; see section 0):

#### `transform/macros/risk_level_rank.sql`

```sql
{# LOW=1 ... EXTREME=4, so risk levels can be compared and ordered #}
{% macro risk_level_rank(column) -%}
    case {{ column }}
        when 'LOW' then 1
        when 'MEDIUM' then 2
        when 'HIGH' then 3
        when 'EXTREME' then 4
    end
{%- endmacro %}
```

#### `transform/models/staging/stg_live_risk_history.sql`

```sql
select
    upper(base_asset) as base_asset,
    price,
    return_24h,
    vol_1h,
    vol_24h,
    max_drawdown_24h,
    risk_score,
    risk_level,
    main_driver,
    computed_at
from {{ source('riskcoin', 'live_risk_history') }}
```

#### `transform/models/marts/fct_coin_risk_hourly.sql`

```sql
{{
    config(
        materialized='incremental',
        unique_key=['base_asset', 'hour_start'],
        incremental_strategy='delete+insert'
    )
}}
-- One row per coin per hour: the last risk score computed in that hour.
-- Keeps history forever, even though live_risk_history is only retained for 30 days.
with history as (
    select * from {{ ref('stg_live_risk_history') }}
    {% if is_incremental() %}
    -- Rebuild the latest hour already in the table (it may have been partial) and everything after it
    where computed_at >= (select max(hour_start) from {{ this }})
    {% endif %}
),
ranked as (
    select
        *,
        date_trunc('hour', computed_at, 'UTC') as hour_start,
        row_number() over (
            partition by base_asset, date_trunc('hour', computed_at, 'UTC')
            order by computed_at desc
        ) as row_in_hour
    from history
)
select
    base_asset,
    hour_start,
    computed_at as scored_at,
    price,
    return_24h,
    vol_1h,
    vol_24h,
    max_drawdown_24h,
    risk_score,
    risk_level,
    {{ risk_level_rank('risk_level') }} as risk_level_rank,
    main_driver
from ranked
where row_in_hour = 1
```

#### `transform/models/marts/mart_trader_watchlist.sql`

```sql
-- The trader's watchlist: one row per currently scored coin, with how its risk changed
-- since about 24 hours and 7 days ago. Read by the dashboard, the API and the daily email.
with latest as (
    select * from {{ ref('stg_live_risk') }}
),
hourly as (
    select * from {{ ref('fct_coin_risk_hourly') }}
),
as_of as (
    select max(computed_at) as scored_at from latest
),
-- The last hourly score at or before 24 h ago, but not older than 26 h, so a gap in the
-- stream shows as "no comparison" instead of comparing against a stale score
score_24h as (
    select distinct on (hourly.base_asset)
        hourly.base_asset, hourly.risk_score, hourly.risk_level
    from hourly, as_of
    where hourly.hour_start <= as_of.scored_at - interval '24 hours'
      and hourly.hour_start >  as_of.scored_at - interval '26 hours'
    order by hourly.base_asset, hourly.hour_start desc
),
score_7d as (
    select distinct on (hourly.base_asset)
        hourly.base_asset, hourly.risk_score, hourly.risk_level
    from hourly, as_of
    where hourly.hour_start <= as_of.scored_at - interval '7 days'
      and hourly.hour_start >  as_of.scored_at - interval '7 days 2 hours'
    order by hourly.base_asset, hourly.hour_start desc
)
select
    latest.base_asset,
    coalesce(dim_coin.coin_name, latest.base_asset)            as coin_name,
    coalesce(dim_coin.market_cap_tier, 'unranked')             as market_cap_tier,
    latest.price,
    latest.return_24h,
    latest.vol_24h,
    latest.max_drawdown_24h,
    latest.risk_score,
    latest.risk_level,
    latest.main_driver,
    rank() over (order by latest.risk_score desc)              as risk_rank,
    score_24h.risk_score                                       as risk_score_24h_ago,
    score_24h.risk_level                                       as risk_level_24h_ago,
    round((latest.risk_score - score_24h.risk_score)::numeric, 1) as risk_change_24h,
    score_7d.risk_score                                        as risk_score_7d_ago,
    round((latest.risk_score - score_7d.risk_score)::numeric, 1)  as risk_change_7d,
    case
        when score_24h.risk_level is null then 'NEW'
        when {{ risk_level_rank('latest.risk_level') }} > {{ risk_level_rank('score_24h.risk_level') }} then 'UP'
        when {{ risk_level_rank('latest.risk_level') }} < {{ risk_level_rank('score_24h.risk_level') }} then 'DOWN'
        else 'SAME'
    end                                                        as level_trend_24h,
    latest.computed_at                                         as scored_at
from latest
left join {{ ref('dim_coin') }} as dim_coin using (base_asset)
left join score_24h using (base_asset)
left join score_7d using (base_asset)
```

#### `transform/models/marts/metricflow_time_spine_hourly.sql`

```sql
-- Hourly time spine for the MetricFlow semantic layer (from 2025-01-01 to a year ahead)
{{ config(materialized='table') }}
select hour_start as date_hour
from generate_series(
    '2025-01-01'::timestamptz,
    date_trunc('hour', current_timestamp) + interval '365 days',
    interval '1 hour'
) as hour_start
```

#### `transform/models/marts/_trader.yml`

```yaml
version: 2

models:
  - name: fct_coin_risk_hourly
    description: >
      One row per coin per hour with the last live risk score of that hour. Built
      incrementally from live_risk_history and kept forever.
    data_tests:
      - unique_combination:
          arguments:
            columns: [base_asset, hour_start]
    columns:
      - name: base_asset
        data_tests:
          - not_null
          - relationships:
              arguments:
                to: ref('dim_coin')
                field: base_asset
      - name: hour_start
        data_tests: [not_null]
      - name: risk_score
        data_tests: [not_null]
      - name: risk_level
        data_tests:
          - accepted_values:
              arguments:
                values: ["LOW", "MEDIUM", "HIGH", "EXTREME"]
      - name: main_driver
        description: The risk component that adds the most to the score.
        data_tests:
          - accepted_values:
              arguments:
                values: ["vol_24h", "vol_1h", "drawdown", "abs_return"]

  - name: mart_trader_watchlist
    description: >
      The trader watchlist: every currently scored coin with its risk level, main driver,
      rank, and change in risk score since about 24 hours and 7 days ago.
    columns:
      - name: base_asset
        data_tests: [unique, not_null]
      - name: level_trend_24h
        description: UP or DOWN when the risk level changed since 24 h ago, NEW when there is no score to compare.
        data_tests:
          - accepted_values:
              arguments:
                values: ["UP", "DOWN", "SAME", "NEW"]

  - name: metricflow_time_spine_hourly
    description: Hourly time spine used by the MetricFlow semantic layer.
    time_spine:
      standard_granularity_column: date_hour
    columns:
      - name: date_hour
        granularity: hour

unit_tests:
  - name: watchlist_flags_level_changes_against_24h_ago
    model: mart_trader_watchlist
    given:
      - input: ref('stg_live_risk')
        rows:
          - {base_asset: SOL, risk_score: 80, risk_level: EXTREME, computed_at: "2026-12-20 12:00:00+00"}
          - {base_asset: BTC, risk_score: 20, risk_level: LOW, computed_at: "2026-12-20 12:00:00+00"}
          - {base_asset: NEW, risk_score: 40, risk_level: MEDIUM, computed_at: "2026-12-20 12:00:00+00"}
      - input: ref('fct_coin_risk_hourly')
        rows:
          - {base_asset: SOL, hour_start: "2026-12-19 12:00:00+00", risk_score: 55, risk_level: HIGH}
          - {base_asset: BTC, hour_start: "2026-12-19 12:00:00+00", risk_score: 30, risk_level: MEDIUM}
      - input: ref('dim_coin')
        rows:
          - {base_asset: SOL, coin_name: Solana, market_cap_tier: mega}
    expect:
      rows:
        - {base_asset: SOL, level_trend_24h: UP, risk_change_24h: 25.0, market_cap_tier: mega}
        - {base_asset: BTC, level_trend_24h: DOWN, risk_change_24h: -10.0, market_cap_tier: unranked}
        - {base_asset: NEW, level_trend_24h: NEW, risk_change_24h: null, market_cap_tier: unranked}
```

#### `transform/models/semantic/_semantic_models.yml`

```yaml
version: 2

# MetricFlow semantic layer: each business metric is defined once here, so the dashboard,
# the API, Power BI and any AI assistant use the same definitions.

semantic_models:
  - name: coin
    description: One row per coin, with its market-cap tier.
    model: ref('dim_coin')
    entities:
      - name: coin
        type: primary
        expr: base_asset
    dimensions:
      - name: coin_name
        type: categorical
      - name: market_cap_tier
        type: categorical

  - name: coin_risk_hourly
    description: Hourly live risk score per coin.
    model: ref('fct_coin_risk_hourly')
    defaults:
      agg_time_dimension: risk_hour
    primary_entity: coin_hour
    entities:
      - name: coin
        type: foreign
        expr: base_asset
    dimensions:
      - name: risk_hour
        type: time
        expr: hour_start
        type_params:
          time_granularity: hour
      - name: risk_level
        type: categorical
      - name: main_driver
        type: categorical
    measures:
      - name: risk_score_avg
        agg: average
        expr: risk_score
      - name: risk_score_max
        agg: max
        expr: risk_score
      - name: vol_24h_avg
        agg: average
        expr: vol_24h
      - name: max_drawdown_24h_avg
        agg: average
        expr: max_drawdown_24h
      - name: coins_scored
        agg: count_distinct
        expr: base_asset
      - name: high_risk_coins
        agg: count_distinct
        expr: "case when risk_level in ('HIGH', 'EXTREME') then base_asset end"

  - name: coin_daily
    description: Daily price, return and realized volatility per coin.
    model: ref('fct_coin_daily')
    defaults:
      agg_time_dimension: price_date
    primary_entity: coin_day
    entities:
      - name: coin
        type: foreign
        expr: base_asset
    dimensions:
      - name: price_date
        type: time
        type_params:
          time_granularity: day
    measures:
      - name: realized_vol_avg
        agg: average
        expr: realized_vol_annualized
      - name: daily_return_avg
        agg: average
        expr: daily_return

metrics:
  - name: avg_risk_score
    label: Average risk score
    description: Average 0-100 risk score across coins.
    type: simple
    type_params:
      measure: risk_score_avg
  - name: max_risk_score
    label: Highest risk score
    type: simple
    type_params:
      measure: risk_score_max
  - name: coins_scored
    label: Coins scored
    type: simple
    type_params:
      measure: coins_scored
  - name: high_risk_coins
    label: High-risk coins
    description: Coins at HIGH or EXTREME risk.
    type: simple
    type_params:
      measure: high_risk_coins
  - name: high_risk_share
    label: Share of coins at high risk
    type: ratio
    type_params:
      numerator: high_risk_coins
      denominator: coins_scored
  - name: avg_vol_24h
    label: Average 24h volatility (annualized)
    type: simple
    type_params:
      measure: vol_24h_avg
  - name: avg_max_drawdown_24h
    label: Average 24h max drawdown
    type: simple
    type_params:
      measure: max_drawdown_24h_avg
  - name: avg_risk_score_change_24h
    label: Change in average risk score vs 24h ago
    type: derived
    type_params:
      expr: current - day_ago
      metrics:
        - name: avg_risk_score
          alias: current
        - name: avg_risk_score
          alias: day_ago
          offset_window: 1 day
  - name: avg_realized_vol
    label: Average realized volatility (daily, annualized)
    type: simple
    type_params:
      measure: realized_vol_avg
  - name: avg_daily_return
    label: Average daily return
    type: simple
    type_params:
      measure: daily_return_avg
```

**2c. How to query the semantic layer.** Add these examples to the README:

```bash
cd transform
mf query --metrics avg_risk_score,high_risk_coins --group-by coin__market_cap_tier
mf query --metrics avg_risk_score,avg_risk_score_change_24h --group-by metric_time__day --order -metric_time__day --limit 7
```

Metrics with an `offset_window` (`avg_risk_score_change_24h`) must be grouped by `metric_time`, not
`risk_hour`. That's a MetricFlow rule.

**2d. CI.** Add a `dbt` job to `.github/workflows/ci.yml` with the same `postgres:18` service as the
`integration` job. It should:

- Install `requirements.txt` and `requirements-dbt.txt`.
- Create the tables with `python -c "from src.database.schema import create_tables; from sqlalchemy import create_engine; create_tables(create_engine('postgresql+psycopg2://riskcoin:riskcoin@localhost:5432/riskcoin_test'))"`.
- Set the env vars `POSTGRESQL_USER/PASSWORD/DB` and `DBT_HOST=localhost`, `DBT_PORT=5432`.
- Run `dbt build` and `mf validate-configs` in `transform/` with `--profiles-dir .`.

**Checks:** `make dbt-build` against your running stack, `make mf-validate`, the CI dbt job green.
**Commit:** `Add trader watchlist marts and MetricFlow semantic layer`

---

## Phase 3: Email risk alerts and daily digest

**Alert rules (pure functions, fully unit tested):**

- **When to alert:** when a coin's risk level goes **up** to `min_level` or higher (default `HIGH`), for
  example MEDIUM → HIGH or HIGH → EXTREME.
- **First time a coin is seen:** record its state, no alert. This stops an email flood on the first run.
- **Cooldown:** don't alert the same coin again within `cooldown_hours` (default 6), unless it reaches a
  level **higher** than its last alert.
- **Level goes down:** update the state silently, so a later rise can alert again.
- **Batching:** all alerts from one run go out in **one email**.

**Files:**

- `config/alerts.yaml`:
  ```yaml
  min_level: HIGH        # alert when a coin rises to this level or above
  cooldown_hours: 6      # don't repeat an alert for the same coin within this window
  digest:
    top_n: 10            # riskiest coins in the daily email
    movers_n: 5          # biggest risers and fallers in the daily email
  ```
- `src/alerts/__init__.py`
- `src/alerts/rules.py`:
  - `LEVEL_RANK = {"LOW": 1, "MEDIUM": 2, "HIGH": 3, "EXTREME": 4}`
  - `find_level_increases(current, state, now, min_level, cooldown)`. `current` has the columns
    `base_asset, coin_name, risk_score, risk_level, main_driver`. `state` has
    `base_asset, last_level, last_alerted_level, last_alerted_at`. It returns a list of alert dicts
    (`base_asset, coin_name, old_level, new_level, risk_score, main_driver`).
  - `next_state(current, state, alerts, now)` returns the updated state rows.
- `src/alerts/emails.py`. Pure functions that return `(subject, text_body, html_body)`:
  - `build_alert_email(alerts, as_of)`: subject like `RiskCoin: 3 coins moved to higher risk`. The body
    has a table of coin, old → new level, score and the driver in plain words.
  - `build_digest_email(watchlist, as_of, top_n, movers_n)`: the riskiest coins, the biggest 24 h risers
    and fallers, and the count of coins by level.
  - Plain-word driver labels:
    `{"vol_24h": "large swings over 24h", "vol_1h": "large swings in the last hour", "drawdown": "sharp drop from its high", "abs_return": "big 24h price move"}`.
  - Every email ends with a one-line disclaimer: *"Risk scores rank coins against each other and are not
    financial advice."*
- `src/alerts/sender.py`:
  - `SmtpSettings.from_env()` reads `SMTP_HOST`, `SMTP_PORT` (default 587), `SMTP_USER`,
    `SMTP_PASSWORD`, `ALERT_EMAIL_FROM` and `ALERT_EMAIL_TO` (comma-separated).
  - `send_email(settings, subject, text, html)` uses `smtplib.SMTP` + `starttls()` with a 30 s timeout,
    sending a multipart/alternative message.
  - **Dry-run mode:** if `SMTP_HOST` or `ALERT_EMAIL_TO` is empty, log the email instead of sending it, and
    return `"DRY_RUN"`. The stack must still work without SMTP set up.
- **Tables** in `schema.py`:
  ```sql
  CREATE TABLE IF NOT EXISTS risk_alert_state (
      base_asset          VARCHAR(30) PRIMARY KEY,
      last_level          VARCHAR(20) NOT NULL,
      last_alerted_level  VARCHAR(20),
      last_alerted_at     TIMESTAMPTZ,
      updated_at          TIMESTAMPTZ NOT NULL
  );
  CREATE TABLE IF NOT EXISTS risk_alert_log (
      id          BIGSERIAL PRIMARY KEY,
      alert_type  VARCHAR(20) NOT NULL,   -- LEVEL_UP or DIGEST
      base_asset  VARCHAR(30),
      old_level   VARCHAR(20),
      new_level   VARCHAR(20),
      risk_score  DOUBLE PRECISION,
      status      VARCHAR(20) NOT NULL,   -- SENT, DRY_RUN or FAILED
      sent_at     TIMESTAMPTZ NOT NULL
  );
  ```
- `src/jobs/risk_alerts.py`. `run_once(engine)` does the following, with audit `pipeline_name='risk_alerts'`
  and `--every N` support like `compute_live_risk.py`:
  1. Read `live_risk` joined to `coin_catalog` for names.
  2. Read `risk_alert_state`.
  3. Detect the alerts and send one email.
  4. In one transaction: upsert the state and insert the log rows.
  5. If sending fails, log the alerts as `FAILED` and **don't** advance `last_alerted_*`, so they retry
     next run.
- `src/jobs/daily_digest.py`. Reads `marts.mart_trader_watchlist` and sends the digest, with audit
  `pipeline_name='risk_digest'`. If the mart doesn't exist yet, finish the audit as `SKIPPED` with a clear
  message.

**Wiring:**

- `.env.example`: add the SMTP variables with placeholders, plus a comment that Gmail needs an *app
  password*, not the account password.
- `docker-compose.yml`: pass the SMTP variables through the shared env anchor. Don't add a new service;
  Dagster runs the jobs.
- `orchestration/definitions.py`:
  - Add an asset `risk_alerts` that depends on `["riskcoin", "live_risk"]`, in the `alerts` group, with
    `RETRY`. Schedule it every 15 minutes (`*/15 * * * *`, UTC).
  - Add an asset `risk_digest` that depends on the dbt asset for `mart_trader_watchlist`. Check the real key
    with `dagster asset list -m orchestration.definitions`. Schedule it daily at `20 13 * * *` UTC (8:20 am
    US Eastern in winter), after the hourly dbt run at :10.
  - Return `MaterializeResult` metadata: alerts sent and status.
- `Makefile`: add `alerts` (one run) and `digest` (one run) targets.

**Tests:**

- `tests/test_alert_rules.py`: first-seen means no alert; MEDIUM→HIGH alerts; HIGH→EXTREME within the
  cooldown alerts (higher level); HIGH→MEDIUM→HIGH within the cooldown doesn't alert; after the cooldown it
  alerts; LOW→MEDIUM doesn't alert at `min_level=HIGH`.
- `tests/test_alert_emails.py`: the subject counts coins; every coin appears in the text and HTML; driver
  labels are in plain words; the disclaimer is present.
- `tests/test_alert_sender.py`: dry run with no SMTP; with settings, monkeypatch `smtplib.SMTP` and check
  `starttls`, `login` and `send_message` are called with the right recipients.

**Checks:** `make test`, `ruff check .`, `dagster definitions validate -m orchestration.definitions`, plus one
manual `make alerts` run in dry-run mode, showing the email in the log.
**Commit:** `Add email risk alerts and daily digest`

---

## Phase 4: Read-only REST API (FastAPI)

**Files:**

- `app/api_queries.py`: plain SQL query functions taking an engine, all `SELECT` only, all parameterized.
  They read `marts.mart_trader_watchlist` and `marts.fct_coin_risk_hourly`.
- `app/api.py`: FastAPI app titled "RiskCoin API", with Pydantic response models and the engine provided by
  a dependency (`get_engine`) so tests can override it.

| Endpoint | Returns |
|---|---|
| `GET /health` | `{"status": "ok", "scored_at": …, "coins": …}`; 503 if the database or mart isn't available |
| `GET /watchlist?level=&tier=&limit=20&sort=risk\|change_24h` | watchlist rows; `level` and `tier` validated against the allowed values |
| `GET /coins/{symbol}` | one watchlist row; symbol is case-insensitive; 404 if unknown |
| `GET /coins/{symbol}/history?hours=168` | hourly scores from `fct_coin_risk_hourly`; `hours` from 1 to 720 |
| `GET /movers?window=24h\|7d&limit=5` | `{"rising": [...], "falling": [...]}` by `risk_change_24h` or `risk_change_7d` |

**Wiring:**

- Add `fastapi==0.168.4` and `uvicorn==0.58.0` to `requirements.txt`, and `httpx==0.29.0` (for
  `TestClient`) to `requirements-dev.txt`.
- Add an `api` service to `docker-compose.yml` using the `*app` anchor, with command
  `uvicorn app.api:app --host 0.0.0.0 --port 8010` and ports `"8010:8010"`. Port 8000 is taken by the
  producer's metrics.
- Add a `make api` target to run it locally.
- Add the API to the README's service table (`http://localhost:8010/docs`).

**Tests:** `tests/test_api.py` uses `app.dependency_overrides` with fake query functions (no database). Cover
200 responses and response shapes, 404 for an unknown coin, 422 for an invalid `level` or `hours`, and
symbol case-insensitivity.

**Checks:** `make test`, `ruff check .`, `docker compose config --quiet`, then `curl localhost:8010/watchlist`
against the running stack.
**Commit:** `Add read-only RiskCoin API`

---

## Phase 5: "Trader watchlist" tab in the Streamlit dashboard

In `app/dashboard.py`, add a **first** tab, "Trader watchlist", before the existing tabs in `live_page`:

- **KPI row** (`st.metric`): coins scored; coins at HIGH or EXTREME; the biggest 24 h riser (symbol and
  `+x.x`).
- **Two small tables side by side:** "Rising risk (24h)" and "Falling risk (24h)", top 5 by
  `risk_change_24h`.
- **Full watchlist table:**
  - Columns: rank, coin, tier, risk level, score, 24 h change with ▲/▼, 7 d change, and the main driver in
    plain words (reuse the labels from `src/alerts/emails.py`; don't duplicate them).
  - Respect the existing sidebar filters (`levels`, `search`) where they apply.
- **Coin risk history:** a select box for the coin, and a line chart of `risk_score` by `hour_start` for the
  last 7 days from `marts.fct_coin_risk_hourly`.
- **If the marts don't exist yet** (dbt hasn't run), show `st.info("The watchlist appears after the first
  hourly dbt run (or run: make dbt-build).")` instead of an error.

Put formatting helpers (trend arrow, driver label) in pure functions, and test them in
`tests/test_dashboard.py` following its existing style.

**Checks:** `make test`, `ruff check .`, then open http://localhost:8501 and check that the tab works.
Save a screenshot to `docs/dashboard-trader-watchlist.png`.
**Commit:** `Add trader watchlist tab to the dashboard`

---

## Phase 6: Power BI guide (`docs/powerbi.md`)

Power BI Desktop only runs on Windows, so Claude Code writes the guide and Anh builds the report from it.
The guide must include:

1. **Prerequisites:**
   - Power BI Desktop (free, Windows). On a Mac, use a Windows VM or a lab PC.
   - The stack running, with dbt run at least once.
2. **Connect:**
   - Get Data → PostgreSQL database.
   - Server `localhost:5433` (or the AWS host), database `RiskCoin`, **Import** mode.
   - Tables: `marts.mart_trader_watchlist`, `marts.fct_coin_risk_hourly`, `marts.dim_coin`,
     `marts.fct_coin_daily`.
   - Recommend a read-only database user, and show the `CREATE ROLE … GRANT SELECT ON ALL TABLES IN SCHEMA
     marts` SQL.
3. **Model:**
   - `dim_coin[base_asset]` one-to-many to `fct_coin_risk_hourly[base_asset]` and to
     `fct_coin_daily[base_asset]`.
   - One-to-one to `mart_trader_watchlist[base_asset]`.
   - Mark a date table, or use `hour_start` directly.
4. **DAX measures.** They use the **same names and definitions as the MetricFlow metrics**, so numbers match
   the semantic layer. Put this table in the guide too:
   ```DAX
   Avg Risk Score = AVERAGE ( fct_coin_risk_hourly[risk_score] )
   Coins Scored = DISTINCTCOUNT ( fct_coin_risk_hourly[base_asset] )
   High Risk Coins =
       CALCULATE ( DISTINCTCOUNT ( fct_coin_risk_hourly[base_asset] ),
                   fct_coin_risk_hourly[risk_level] IN { "HIGH", "EXTREME" } )
   High Risk Share = DIVIDE ( [High Risk Coins], [Coins Scored] )
   Avg Vol 24h = AVERAGE ( fct_coin_risk_hourly[vol_24h] )
   Avg Max Drawdown 24h = AVERAGE ( fct_coin_risk_hourly[max_drawdown_24h] )
   Avg Realized Vol = AVERAGE ( fct_coin_daily[realized_vol_annualized] )
   Avg Daily Return = AVERAGE ( fct_coin_daily[daily_return] )
   ```
5. **Report pages:**
   - **Watchlist:** KPI cards, a slicer for tier and level, and a table with conditional formatting on
     risk level and ▲/▼ change.
   - **Movers:** a bar chart of the top 5 / bottom 5 by `risk_change_24h`.
   - **Coin drill-through:** risk score and price over `hour_start`.
6. **Refresh:**
   - Manual refresh in Desktop.
   - For a published report, scheduled refresh needs an on-premises data gateway, or a cloud-hosted
     database (the Terraform AWS setup).
7. **Showcase:** save a screenshot as `docs/powerbi-watchlist.png` and add it to the README.
8. **One honest note:** MetricFlow can't feed Power BI directly without dbt Cloud. That's why the DAX
   measures copy the semantic layer's definitions, and the guide says so.

**Commit:** `Add Power BI setup guide`

---

## Phase 7: Product documentation (README)

- **New opening section, "RiskCoin for crypto traders"** (before Architecture): who it's for, the problem,
  what it does in three bullets (watchlist, explained risk, alerts), and the business questions table from
  section 0.
- **Update the Mermaid architecture:** add `live_risk_history` → dbt (`fct_coin_risk_hourly`,
  `mart_trader_watchlist`) → semantic layer (MetricFlow) → consumers (Streamlit trader tab, FastAPI, Power
  BI, email alerts and digest).
- **New "Metrics (semantic layer)" section:** a table of each metric's name, definition and grain, from
  `_semantic_models.yml`, plus the `mf query` examples from 2c.
- **Quickstart:** the SMTP setup (optional; dry-run without it), the API at `:8010/docs`, `make alerts`,
  `make digest`, `make mf-validate`.
- **Features:** short paragraphs on risk history, risk drivers, the watchlist mart, the semantic layer,
  alerts and the digest, and the API.
- **Tech stack:** add FastAPI, dbt MetricFlow and SMTP email.
- **By the numbers:** update the automated test count, the dbt model and test counts, and the semantic
  layer metric count. Get the real numbers by running the tests; don't estimate them.
- **Limitations:**
  - Keep "pipeline health checks don't send alerts" if it's still true.
  - Add "risk scores are relative (riskier than the rest of the market), not absolute, and not financial
    advice."
  - Add "the semantic layer is queried with the MetricFlow CLI; serving it to BI tools over an API needs dbt
    Cloud or a tool like Cube."

**Commit:** `Document RiskCoin as a trader product`

---

## Phase 8: Final verification and handoff

Run everything and report the results:

1. `ruff check .` is clean.
2. `make test` passes. Report the new count.
3. `make test-db` passes.
4. `docker compose up -d --build` starts all services, including `api`.
5. `make dbt-build` passes, and so does `make mf-validate`. Run one `mf query` example and paste its output.
6. `curl localhost:8010/health`, `/watchlist?limit=5` and `/movers` all return data.
7. `make alerts` in dry-run mode logs an email (or a real email, if SMTP is set).
8. The dashboard's Trader watchlist tab renders. Take a screenshot.
9. `dagster definitions validate -m orchestration.definitions` passes.
10. Open a PR from `feature/trader-product` into `dev`. The description lists the phases, the checks above
    and the screenshots.

**Out of scope (don't build):** a second price source, multi-broker Kafka, user accounts or a web front end,
and trading or order execution.
