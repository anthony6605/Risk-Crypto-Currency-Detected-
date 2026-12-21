# Power BI report on the RiskCoin marts

How to build a trader watchlist report in Power BI Desktop from the dbt tables in the `marts` schema.

## 1. Prerequisites

- Power BI Desktop (free, Windows only). On a Mac, use a Windows virtual machine or a lab PC.
- The RiskCoin stack running (`make up`), with dbt run at least once (`make dbt-build`).
- At least one scored coin. A coin needs 60 price updates in 24 hours, about 10 hours of polling, so on a
  new setup the watchlist is empty at first.

## 2. Connect

### Create a read-only user

Run this once in `make psql`, with your own password:

```sql
CREATE ROLE powerbi LOGIN PASSWORD 'choose_a_password';
GRANT USAGE ON SCHEMA marts TO powerbi;
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO powerbi;
-- dbt recreates most of these tables on every run, which drops the grant above.
-- This line gives the same access to every table dbt creates from now on.
ALTER DEFAULT PRIVILEGES IN SCHEMA marts GRANT SELECT ON TABLES TO powerbi;
```

Default privileges only cover tables created by the user who runs the last line, so run it as the same user
dbt uses (`POSTGRESQL_USER` in `.env`; `make psql` already does).

### Load the tables

1. **Get Data → PostgreSQL database**.
2. Server `localhost:5433`, database `RiskCoin`, data connectivity mode **Import**.
   - In a virtual machine or on another PC, `localhost` is that machine. Use the IP address of the computer
     running the stack instead, for example `192.168.1.20:5433`.
   - The AWS server in `infra/` accepts no inbound connections. Forward its port 5433 to your PC with AWS
     Session Manager (`AWS-StartPortForwardingSession`), then connect to `localhost` and the local port.
3. Sign in on the **Database** tab with the `powerbi` user. The local PostgreSQL doesn't use TLS, so if Power BI
   reports an encryption or certificate error, turn off **Encrypt connection** in **File → Options and
   settings → Data source settings → Edit Permissions**. Only do that on a network you trust.
4. Select these tables:

| Table | One row per |
|---|---|
| `marts.mart_trader_watchlist` | scored coin, with its current risk and 24 h / 7 d change |
| `marts.fct_coin_risk_hourly` | coin and hour, with the last risk score of that hour |
| `marts.dim_coin` | coin, with its name and market-cap tier |
| `marts.fct_coin_daily` | coin and day, with price, return and realized volatility |

Rename them in Power BI to drop the `marts ` prefix, so the measures below work as written.

## 3. Model

In **Model view**, create these relationships:

| From | To | Cardinality |
|---|---|---|
| `dim_coin[base_asset]` | `fct_coin_risk_hourly[base_asset]` | one to many |
| `dim_coin[base_asset]` | `fct_coin_daily[base_asset]` | one to many |
| `dim_coin[base_asset]` | `mart_trader_watchlist[base_asset]` | one to one |

Use `dim_coin` fields (`coin_name`, `market_cap_tier`) in slicers, so one slicer filters every table.

For line charts, use `hour_start` directly on the axis. For time intelligence (month to date, previous day),
add a date table, mark it as a date table, and relate it to `fct_coin_daily[price_date]`. Times are stored in
UTC.

## 4. Measures (DAX)

These use the same names and definitions as the MetricFlow metrics in
`transform/models/semantic/_semantic_models.yml`, so the numbers match the semantic layer.

MetricFlow can't feed Power BI directly without dbt Cloud, so the definitions are copied here by hand. If a
metric changes in the semantic layer, change it here and in the report too.

| Measure | MetricFlow metric |
|---|---|
| Avg Risk Score | `avg_risk_score` |
| Coins Scored | `coins_scored` |
| High Risk Coins | `high_risk_coins` |
| High Risk Share | `high_risk_share` |
| Avg Vol 24h | `avg_vol_24h` |
| Avg Max Drawdown 24h | `avg_max_drawdown_24h` |
| Avg Realized Vol | `avg_realized_vol` |
| Avg Daily Return | `avg_daily_return` |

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

- **They cover the whole period in view.** Without a time filter, High Risk Coins counts every coin that was
  *ever* HIGH or EXTREME. For "right now", use `mart_trader_watchlist` fields, or filter `hour_start`.
- **Format the last five as percentages.** The tables store fractions: 0.05 means 5%.

## 5. Report pages

**Watchlist**
- Cards: count of `mart_trader_watchlist[base_asset]`, the same count filtered to HIGH and EXTREME, and the
  largest `risk_change_24h`.
- Slicers: `dim_coin[market_cap_tier]` and `mart_trader_watchlist[risk_level]`.
- Table: `risk_rank`, `coin_name`, `market_cap_tier`, `risk_level`, `risk_score`, `risk_change_24h`,
  `risk_change_7d`, `main_driver`. Set the numeric columns to **Don't summarize**.
- Conditional formatting: background color on `risk_level`, and the custom number format
  `▲ 0.0;▼ 0.0;0.0` on the two change columns.
- `main_driver` is where the coin stands out most vs other coins. In plain words: `vol_24h` is large swings
  over 24h, `vol_1h` is large swings in the last hour, `drawdown` is a sharp drop from its high, and
  `abs_return` is a big 24h price move.

**Movers**
- Two bar charts of `risk_change_24h` by `base_asset`, one with a Top 5 filter and one with a Bottom 5 filter.

**Coin drill-through**
- Add `dim_coin[base_asset]` as the drill-through field.
- Line chart: average `risk_score` over `hour_start`.
- Line chart: average `price` over `hour_start`.

Add a text box to the report: "Risk scores rank coins against each other and are not financial advice."

## 6. Refresh

- In Power BI Desktop, click **Refresh**. dbt updates the marts hourly at :10 once its schedule is turned on
  in Dagster, so refreshing more often than that shows the same data.
- A published report can't reach a database on your computer by itself. Scheduled refresh needs an on-premises
  data gateway, or a database that Power BI can reach in the cloud. The Terraform AWS setup in `infra/` blocks
  inbound connections, so it needs a gateway too, or a network rule you add yourself.

## 7. Showcase

Save a screenshot of the Watchlist page as `docs/powerbi-watchlist.png` and add it to the README.
