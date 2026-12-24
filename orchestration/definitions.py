from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets
from sqlalchemy import text

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DBT_DIR = PROJECT_ROOT / "transform"

dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()

RETRY = dg.RetryPolicy(max_retries=3, delay=30, backoff=dg.Backoff.EXPONENTIAL)

# The producer polls CoinGecko every 10 minutes, so the newest bar is normally up to about
# 15 minutes old. Older than 25 minutes means the producer, Kafka or the consumer has stopped.
MAX_BAR_LAG_SECONDS = 1500


# ---------------------------------------------------------------- streaming tables
# Written continuously by the Docker services, not by Dagster. Declaring them makes
# them appear in the lineage graph as the upstream of the dbt models.
stream_tables = [
    dg.AssetSpec(
        key=["riskcoin", table],
        group_name="streaming",
        description=f"public.{table}, written continuously by the {writer}.",
        kinds={"postgres"},
    )
    for table, writer in [
        ("price_bars_1m", "Kafka consumer"),
        ("live_risk", "live risk job"),
        ("live_risk_history", "live risk job"),
        ("pipeline_audit", "pipeline services"),
    ]
]


# ---------------------------------------------------------------- batch assets
@dg.asset(
    key=["riskcoin", "coin_catalog"],
    group_name="ingestion",
    retry_policy=RETRY,
    kinds={"python", "postgres"},
    description="Symbol to CoinGecko id mapping from the top 1,000 coins.",
)
def coin_catalog(context: dg.AssetExecutionContext):
    from src.database.connection import get_engine
    from src.database.schema import create_tables
    from src.ingestion.coingecko import CoinGeckoClient
    from src.jobs.refresh_coin_catalog import run_once

    engine = get_engine()
    create_tables(engine)
    run_once(engine, CoinGeckoClient())
    with engine.connect() as connection:
        symbols = connection.execute(text("SELECT COUNT(*) FROM coin_catalog")).scalar_one()
    return dg.MaterializeResult(metadata={"symbols": symbols})


@dg.asset(
    group_name="ingestion",
    retry_policy=RETRY,
    kinds={"python"},
    description="CoinGecko history for the top coins (src/jobs/load_history.py, watermark-based).",
)
def coingecko_history(context: dg.AssetExecutionContext):
    from src.jobs.load_history import run_once

    failed = run_once()  # tries every coin before reporting the ones that failed
    if failed:
        # No retry: it would reload all 100 coins for a few. The next daily run picks the failed ones up.
        # Errors that stop the whole run (database down) are not caught here, so they still retry.
        raise dg.Failure(
            description=f"{len(failed)} coin(s) failed; the others were loaded (see pipeline_audit)",
            metadata={"failed_coins": ", ".join(failed)},
            allow_retries=False,
        )


@dg.asset(
    deps=[coingecko_history, dg.AssetKey(["riskcoin", "price_bars_1m"])],
    group_name="ingestion",
    kinds={"python", "postgres"},
    description="Fills holes in price_bars_1m with CoinGecko history (after sleep or for new coins).",
)
def bar_gaps_filled(context: dg.AssetExecutionContext):
    from src.config.stream import load_config
    from src.database.connection import get_engine
    from src.database.schema import create_tables
    from src.ingestion.coingecko import CoinGeckoClient
    from src.jobs.fill_bar_gaps import run_once

    engine = get_engine()
    create_tables(engine)
    result = run_once(engine, CoinGeckoClient(), load_config()["backfill"]["max_calls_per_month"])
    return dg.MaterializeResult(metadata=result)


@dg.asset(
    key=["riskcoin", "iceberg_price_events"],
    deps=[dg.AssetKey(["riskcoin", "price_bars_1m"])],
    group_name="lakehouse",
    retry_policy=RETRY,
    kinds={"iceberg", "s3"},
    description="Finished hours of stream Bronze, copied into the Iceberg table bronze.price_events.",
)
def iceberg_price_events(context: dg.AssetExecutionContext):
    from src.jobs.load_bronze_to_iceberg import run_once

    return dg.MaterializeResult(metadata={"rows_loaded": run_once()})


@dbt_assets(manifest=dbt_project.manifest_path)
def riskcoin_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


# ---------------------------------------------------------------- emails to the trader
@dg.asset(
    deps=[dg.AssetKey(["riskcoin", "live_risk"])],
    group_name="alerts",
    retry_policy=RETRY,
    kinds={"python"},
    description="One email with the coins that rose to a high risk level (config/alerts.yaml).",
)
def risk_alerts(context: dg.AssetExecutionContext):
    from src.database.connection import get_engine
    from src.database.schema import create_tables
    from src.jobs.risk_alerts import run_once

    engine = get_engine()
    create_tables(engine)
    result = run_once(engine)
    return dg.MaterializeResult(metadata={"alerts": result["alerts"], "status": result["status"]})


@dg.asset(
    deps=[dg.AssetKey(["marts", "mart_trader_watchlist"])],
    group_name="alerts",
    retry_policy=RETRY,
    kinds={"python"},
    description="Daily email: riskiest coins and the biggest risk changes.",
)
def risk_digest(context: dg.AssetExecutionContext):
    from src.database.connection import get_engine
    from src.database.schema import create_tables
    from src.jobs.daily_digest import run_once

    engine = get_engine()
    create_tables(engine)
    result = run_once(engine)
    return dg.MaterializeResult(metadata={"coins": result["coins"], "status": result["status"]})


# ---------------------------------------------------------------- checks
@dg.asset_check(asset=dg.AssetKey(["riskcoin", "price_bars_1m"]), blocking=False)
def price_bars_are_fresh():
    from src.database.connection import get_engine

    with get_engine().connect() as connection:
        lag = connection.execute(
            text("SELECT EXTRACT(EPOCH FROM CURRENT_TIMESTAMP - MAX(bar_start)) FROM price_bars_1m")
        ).scalar()
    lag = None if lag is None else float(lag)
    return dg.AssetCheckResult(
        passed=lag is not None and lag < MAX_BAR_LAG_SECONDS,
        metadata={"lag_seconds": lag if lag is not None else -1.0},
    )


# ---------------------------------------------------------------- jobs and schedules
catalog_job = dg.define_asset_job(
    "daily_catalog",
    # Without the digest: it's downstream of the catalog too, and would be emailed twice a day
    selection=dg.AssetSelection.assets(coin_catalog).downstream() - dg.AssetSelection.assets(risk_digest),
)
dbt_job = dg.define_asset_job("hourly_dbt", selection=dg.AssetSelection.assets(riskcoin_dbt))
history_job = dg.define_asset_job("history_backfill", selection=dg.AssetSelection.assets(coingecko_history))
gaps_job = dg.define_asset_job("fill_bar_gaps", selection=dg.AssetSelection.assets(bar_gaps_filled))
lake_job = dg.define_asset_job(
    "hourly_lake",
    selection=dg.AssetSelection.assets(iceberg_price_events),
    description=(
        "Needs the lakehouse: make up-lake on a laptop, or S3 on AWS. "
        "Leave its schedule off without it."
    ),
)
alerts_job = dg.define_asset_job("risk_alerts_job", selection=dg.AssetSelection.assets(risk_alerts))
digest_job = dg.define_asset_job("daily_digest", selection=dg.AssetSelection.assets(risk_digest))
health_job = dg.define_asset_job("stream_health", selection=dg.AssetSelection.checks(price_bars_are_fresh))

schedules = [
    dg.ScheduleDefinition(job=catalog_job, cron_schedule="15 3 * * *", execution_timezone="UTC"),
    dg.ScheduleDefinition(job=dbt_job, cron_schedule="10 * * * *", execution_timezone="UTC"),
    # Once a day: each run makes about 100 CoinGecko calls (one per coin), and the free
    # plan's 10,000 calls a month are shared with the producer's polling
    dg.ScheduleDefinition(job=history_job, cron_schedule="5 4 * * *", execution_timezone="UTC"),
    # At :50, so the filled bars are in place for the dbt run at :10. No gaps means no API calls.
    dg.ScheduleDefinition(job=gaps_job, cron_schedule="50 */3 * * *", execution_timezone="UTC"),
    # At :20, so the previous hour's Bronze files have settled
    dg.ScheduleDefinition(job=lake_job, cron_schedule="20 * * * *", execution_timezone="UTC"),
    dg.ScheduleDefinition(job=alerts_job, cron_schedule="*/15 * * * *", execution_timezone="UTC"),
    # 8:20 am US Eastern in winter, after the hourly dbt run at :10
    dg.ScheduleDefinition(job=digest_job, cron_schedule="20 13 * * *", execution_timezone="UTC"),
    dg.ScheduleDefinition(job=health_job, cron_schedule="*/15 * * * *", execution_timezone="UTC"),
]

defs = dg.Definitions(
    assets=[
        *stream_tables, coin_catalog, coingecko_history, bar_gaps_filled, iceberg_price_events,
        riskcoin_dbt, risk_alerts, risk_digest,
    ],
    asset_checks=[price_bars_are_fresh],
    jobs=[catalog_job, dbt_job, history_job, gaps_job, lake_job, alerts_job, digest_job, health_job],
    schedules=schedules,
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
