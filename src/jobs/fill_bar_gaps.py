"""Batch repairs the stream: fill holes in price_bars_1m with CoinGecko history.

The stream only knows prices from while it was running. When the laptop slept, or a coin
is new, this job adds the missing past, so the same risk score works on both.

- Last 24 hours: one API call per coin with a gap (CoinGecko returns 5-minute prices).
- 1 to 6 days ago: the hourly Silver history load_history.py already saved, no call per coin.

A bar that exists is never changed, so the job is safe to run again. Only time before a
coin's newest bar is filled: if the stream is down now, the data must still look old, or
the freshness checks would stop noticing.
"""

import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests
from sqlalchemy import text

from src.config.coins import load_coin_config
from src.config.settings import HISTORY_SILVER_DIR
from src.config.stream import load_config
from src.database.connection import get_engine
from src.database.control import close_abandoned_audits, finish_audit, start_audit
from src.database.schema import create_tables
from src.history.gaps import find_gaps, points_in_gaps
from src.ingestion.coingecko import CoinGeckoClient
from src.streaming.bars import build_bars
from src.streaming.producer import MarketFilter

PIPELINE_NAME = "bar_backfill"
REQUEST_DELAY_SECONDS = 2.5

RECENT = timedelta(hours=24)       # CoinGecko's 5-minute prices only cover the last day
OLDEST = timedelta(days=6)         # bars are deleted after 8 days; dbt re-reads the last 7
RECENT_MIN_GAP = timedelta(hours=1)     # 6 missed polls
OLDER_MIN_GAP = timedelta(minutes=90)   # hourly history can't fill anything shorter
RETRY_AFTER = timedelta(hours=6)   # don't ask again and again for prices CoinGecko lacks

COIN_LIST_CALL = "(coin list)"      # audited like a coin, so the budget counts it too

READ_BARS = text(
    "SELECT base_asset, bar_start FROM price_bars_1m WHERE bar_start >= :oldest ORDER BY bar_start"
)

# Each API call has its own audit row with a coin_id, so the audit table counts the calls
CALLS_THIS_MONTH = text(
    """
    SELECT COUNT(*) FROM pipeline_audit
    WHERE pipeline_name = :pipeline_name AND coin_id IS NOT NULL
      AND started_at >= date_trunc('month', CURRENT_TIMESTAMP, 'UTC')
    """
)

RECENTLY_ASKED = text(
    """
    SELECT DISTINCT coin_id FROM pipeline_audit
    WHERE pipeline_name = :pipeline_name AND coin_id IS NOT NULL
      AND status <> 'FAILED' AND started_at >= :since
    """
)

INSERT_BARS = text(
    """
    INSERT INTO price_bars_1m (
        base_asset, bar_start, open, high, low, close, first_event_time, last_event_time, source
    )
    VALUES (
        :base_asset, :bar_start, :open, :high, :low, :close, :first_event_time, :last_event_time,
        'backfill'
    )
    ON CONFLICT (base_asset, bar_start) DO NOTHING
    """
)


def to_points(history):
    """CoinGecko's market_chart/range answer -> timestamp, price."""
    points = pd.DataFrame(history["prices"], columns=["timestamp", "price"])
    points["timestamp"] = pd.to_datetime(points["timestamp"], unit="ms", utc=True)
    return points


def read_silver(coin_id, root=HISTORY_SILVER_DIR):
    path = root / coin_id / "history.parquet"
    if not path.exists():
        return pd.DataFrame({"timestamp": pd.to_datetime([], utc=True), "price": pd.Series(dtype=float)})
    return pd.read_parquet(path, columns=["timestamp", "price"])


def insert_points(engine, base_asset, points):
    """Turn points into bars and add the missing ones. Returns how many bars were added."""
    if points.empty:
        return 0
    events = points.rename(columns={"timestamp": "event_time"}).assign(base_asset=base_asset)
    events["event_id"] = events["event_time"]
    rows = [
        {
            key: value.to_pydatetime() if isinstance(value, pd.Timestamp) else value
            for key, value in row.items()
        }
        for row in build_bars(events).to_dict(orient="records")
    ]
    with engine.begin() as connection:
        # One statement per bar: rowcount is only reliable that way, and there are few
        return sum(connection.execute(INSERT_BARS, row).rowcount for row in rows)


def run_once(engine, client, max_calls_per_month, now=None, silver_root=HISTORY_SILVER_DIR,
             delay=REQUEST_DELAY_SECONDS):
    now = now or datetime.now(timezone.utc)
    result = {"coins_with_gaps": 0, "api_calls": 0, "bars_added": 0, "skipped_budget": 0, "failed": 0}

    close_abandoned_audits(engine, pipeline_name=PIPELINE_NAME)
    with engine.connect() as connection:
        bars = pd.read_sql(READ_BARS, connection, params={"oldest": now - OLDEST - RECENT})
        used = connection.execute(CALLS_THIS_MONTH, {"pipeline_name": PIPELINE_NAME}).scalar_one()
        asked = set(connection.execute(
            RECENTLY_ASKED, {"pipeline_name": PIPELINE_NAME, "since": now - RETRY_AFTER}
        ).scalars())

    gaps = {}
    for base_asset, starts in bars.groupby("base_asset")["bar_start"]:
        newest = starts.max()
        older = find_gaps(starts, now - OLDEST, min(now - RECENT, newest), OLDER_MIN_GAP)
        recent = find_gaps(starts, now - RECENT, newest, RECENT_MIN_GAP)
        if older or recent:
            gaps[base_asset] = (older, recent)

    result["coins_with_gaps"] = len(gaps)
    if not gaps:
        return result

    # Same rules as the producer, so a symbol always means the same coin here and there.
    # Biggest coins come first, so they get their history first if the budget runs out.
    if used >= max_calls_per_month:
        result["skipped_budget"] = len(gaps)
        return result
    settings = load_coin_config()["top_n"]
    exclude = settings.get("exclude", [])
    used += 1
    result["api_calls"] += 1
    audit_id = start_audit(engine, COIN_LIST_CALL, pipeline_name=PIPELINE_NAME)
    try:
        markets = client.get_market_data(currency="usd", limit=min(250, settings["size"] + len(exclude)))
    except requests.RequestException as exc:
        finish_audit(engine, audit_id, "FAILED", error_message=str(exc)[:2000])
        raise
    finish_audit(engine, audit_id, "SUCCESS", rows_extracted=len(markets))

    for market in MarketFilter(settings["size"], exclude).select(markets):
        base_asset, coin_id = market["symbol"].upper(), market["id"]
        older, recent = gaps.get(base_asset, ([], []))

        if older:
            result["bars_added"] += insert_points(
                engine, base_asset, points_in_gaps(read_silver(coin_id, silver_root), older)
            )

        if not recent or coin_id in asked:
            continue
        if used >= max_calls_per_month:
            result["skipped_budget"] += 1
            continue

        time.sleep(delay)
        used += 1
        result["api_calls"] += 1
        audit_id = start_audit(engine, coin_id, pipeline_name=PIPELINE_NAME)
        try:
            history = client.get_market_history_range(
                coin_id=coin_id, currency="usd", start=now - RECENT, end=now
            )
            points = to_points(history)
            added = insert_points(engine, base_asset, points_in_gaps(points, recent))
            finish_audit(engine, audit_id, "SUCCESS", rows_extracted=len(points), rows_loaded=added)
            result["bars_added"] += added
        except (requests.RequestException, KeyError, ValueError) as exc:
            # One coin's problem shouldn't stop the others; the next run tries it again
            finish_audit(engine, audit_id, "FAILED", error_message=str(exc)[:2000])
            result["failed"] += 1

    return result


def main():
    engine = get_engine()
    create_tables(engine)
    result = run_once(engine, CoinGeckoClient(), load_config()["backfill"]["max_calls_per_month"])
    print("Bar gaps: " + ", ".join(f"{key}={value}" for key, value in result.items()))


if __name__ == "__main__":
    main()
