import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
import requests
from sqlalchemy import create_engine, text

from src.database.schema import create_tables
from src.jobs import compute_live_risk
from src.jobs.fill_bar_gaps import run_once

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="set TEST_DATABASE_URL to run database tests"
)

COINS = {"bitcoin": "btc", "ethereum": "eth"}


@pytest.fixture
def engine():
    engine = create_engine(os.environ["TEST_DATABASE_URL"])
    create_tables(engine)
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE price_bars_1m, live_risk, live_risk_history, pipeline_audit"))
    yield engine
    engine.dispose()


@pytest.fixture
def now():
    return datetime.now(timezone.utc).replace(second=0, microsecond=0)


class FakeCoinGecko:
    """5-minute prices of 200, and no network."""

    def __init__(self, broken=()):
        self.broken = broken
        self.asked = []

    def get_market_data(self, currency, limit):
        return [
            {"id": coin_id, "symbol": symbol, "current_price": 1, "high_24h": 1, "low_24h": 1,
             "last_updated": "2026-12-24T00:00:00.000Z"}
            for coin_id, symbol in COINS.items()
        ]

    def get_market_history_range(self, coin_id, currency, start, end):
        self.asked.append(coin_id)
        if coin_id in self.broken:
            raise requests.HTTPError("429 Too Many Requests")
        times = pd.date_range(start, end, freq="5min")
        return {"prices": [[int(t.timestamp() * 1000), 200.0] for t in times]}


def add_stream_bars(engine, base_asset, times, price=100.0):
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO price_bars_1m
                    (base_asset, bar_start, open, high, low, close, first_event_time, last_event_time)
                VALUES (:base, :t, :price, :price, :price, :price, :t, :t)
                """
            ),
            [{"base": base_asset, "t": t, "price": price} for t in times],
        )


def read_bars(engine):
    with engine.connect() as connection:
        return pd.read_sql(text("SELECT * FROM price_bars_1m ORDER BY base_asset, bar_start"), connection)


def every_10_minutes(now, first_hour, last_hour):
    """Polls from `first_hour` hours ago until `last_hour` hours ago."""
    return [now - timedelta(minutes=m) for m in range(int(last_hour * 60) + 5, int(first_hour * 60), 10)]


def fill(engine, client, now, tmp_path, budget=100):
    return run_once(engine, client, budget, now=now, silver_root=tmp_path, delay=0)


def test_a_six_hour_sleep_is_repaired_and_stream_bars_are_untouched(engine, now, tmp_path):
    awake = every_10_minutes(now, 150, 8) + every_10_minutes(now, 2, 0)
    add_stream_bars(engine, "BTC", awake)
    client = FakeCoinGecko()

    result = fill(engine, client, now, tmp_path)

    bars = read_bars(engine)
    filled = bars[bars["source"] == "backfill"]
    assert client.asked == ["bitcoin"]
    assert result["bars_added"] == len(filled) > 60
    assert filled["bar_start"].between(now - timedelta(hours=8, minutes=10), now - timedelta(hours=1)).all()
    stream = bars[bars["source"] == "stream"]
    assert len(stream) == len(awake) and (stream["close"] == 100).all()


def test_running_again_changes_nothing_and_makes_no_calls(engine, now, tmp_path):
    add_stream_bars(engine, "BTC", [now])
    client = FakeCoinGecko()
    fill(engine, client, now, tmp_path)
    before = read_bars(engine)

    result = fill(engine, client, now, tmp_path)

    assert result["bars_added"] == 0
    assert client.asked == ["bitcoin"]
    pd.testing.assert_frame_equal(read_bars(engine), before)


def test_new_coins_get_a_score_after_one_poll(engine, now, tmp_path):
    for base_asset in ("BTC", "ETH"):
        add_stream_bars(engine, base_asset, [now - timedelta(minutes=1)])

    compute_live_risk.run_once(engine)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM live_risk")).scalar_one() == 0

    fill(engine, FakeCoinGecko(), now, tmp_path)
    compute_live_risk.run_once(engine)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM live_risk")).scalar_one() == 2


def test_an_outage_still_looks_like_an_outage(engine, now, tmp_path):
    newest = now - timedelta(hours=5)
    add_stream_bars(engine, "BTC", every_10_minutes(now, 150, 5) + [newest])

    client = FakeCoinGecko()
    fill(engine, client, now, tmp_path)

    assert client.asked == []
    assert read_bars(engine)["bar_start"].max() == newest


def test_older_gaps_use_silver_without_api_calls(engine, now, tmp_path):
    add_stream_bars(engine, "BTC", every_10_minutes(now, 150, 72) + every_10_minutes(now, 48, 0))
    folder = tmp_path / "bitcoin"
    folder.mkdir()
    hours = pd.date_range(end=now, periods=200, freq="h").floor("h")
    pd.DataFrame({"timestamp": hours, "price": 150.0}).to_parquet(folder / "history.parquet")
    client = FakeCoinGecko()

    result = fill(engine, client, now, tmp_path)

    assert client.asked == []
    assert 22 <= result["bars_added"] <= 25


def test_no_gaps_means_no_api_calls(engine, now, tmp_path):
    add_stream_bars(engine, "BTC", every_10_minutes(now, 150, 0))
    assert fill(engine, FakeCoinGecko(), now, tmp_path)["api_calls"] == 0


def test_the_monthly_budget_is_respected_biggest_coin_first(engine, now, tmp_path):
    for base_asset in ("BTC", "ETH"):
        add_stream_bars(engine, base_asset, [now])
    client = FakeCoinGecko()

    result = fill(engine, client, now, tmp_path, budget=2)  # the coin list and one coin

    assert client.asked == ["bitcoin"]
    assert result["skipped_budget"] == 1


def test_one_failed_coin_does_not_stop_the_others_and_is_retried(engine, now, tmp_path):
    for base_asset in ("BTC", "ETH"):
        add_stream_bars(engine, base_asset, [now])

    result = fill(engine, FakeCoinGecko(broken=["bitcoin"]), now, tmp_path)
    assert result["failed"] == 1
    assert set(read_bars(engine).query("source == 'backfill'")["base_asset"]) == {"ETH"}

    client = FakeCoinGecko()
    fill(engine, client, now, tmp_path)
    assert client.asked == ["bitcoin"]
