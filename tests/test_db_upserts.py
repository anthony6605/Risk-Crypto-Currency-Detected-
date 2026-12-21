import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from src.database.schema import create_tables
from src.jobs import daily_digest, risk_alerts
from src.jobs.compute_live_risk import run_once
from src.streaming.bars import build_bars
from src.streaming.consumer import latest_per_coin, upsert_bars, upsert_live_prices

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="set TEST_DATABASE_URL to run database tests"
)


@pytest.fixture
def engine():
    engine = create_engine(os.environ["TEST_DATABASE_URL"])
    create_tables(engine)
    with engine.begin() as connection:
        connection.execute(
            text(
                "TRUNCATE price_bars_1m, live_prices, live_risk, live_risk_history, "
                "risk_alert_state, risk_alert_log"
            )
        )
    yield engine
    engine.dispose()


def to_frame(events):
    df = pd.DataFrame(events)
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True, format="ISO8601")
    df["ingested_at"] = pd.to_datetime(df["ingested_at"], utc=True, format="ISO8601")
    return df


def read_bar(engine):
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT open, high, low, close FROM price_bars_1m")
        ).fetchall()


def test_bar_upsert_is_idempotent(engine, make_event):
    df = to_frame([make_event(price=p, seconds=s) for p, s in [(100, 0), (105, 10), (101, 20)]])
    bars = build_bars(df)

    upsert_bars(engine, bars)
    upsert_bars(engine, bars)  # replay

    assert read_bar(engine) == [(100.0, 105.0, 100.0, 101.0)]


def test_bar_merges_across_flushes_in_any_order(engine, make_event):
    first = [make_event(price=100, seconds=0), make_event(price=95, seconds=10)]
    second = [make_event(price=110, seconds=40), make_event(price=104, seconds=50)]

    upsert_bars(engine, build_bars(to_frame(second)))  # later half arrives first
    upsert_bars(engine, build_bars(to_frame(first)))

    assert read_bar(engine) == [(100.0, 110.0, 95.0, 104.0)]


def test_live_price_ignores_older_events(engine, make_event):
    newer = to_frame([make_event(price=105, seconds=30)])
    older = to_frame([make_event(price=100, seconds=0)])

    upsert_live_prices(engine, latest_per_coin(newer))
    upsert_live_prices(engine, latest_per_coin(older))

    with engine.connect() as connection:
        price = connection.execute(text("SELECT price FROM live_prices")).scalar_one()
    assert price == 105.0


def insert_recent_bars(engine, coins=("BTC", "ETH"), minutes=5):
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    rows = [
        {"base": base, "start": now - timedelta(minutes=i), "price": 100.0 + i * step}
        for step, base in enumerate(coins, start=1)
        for i in range(1, minutes + 1)
    ]
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO price_bars_1m
                    (base_asset, bar_start, open, high, low, close, first_event_time, last_event_time)
                VALUES (:base, :start, :price, :price, :price, :price, :start, :start)
                """
            ),
            rows,
        )


def count_rows(engine, table):
    with engine.connect() as connection:
        return connection.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()


def test_each_risk_run_appends_a_history_snapshot(engine):
    insert_recent_bars(engine)

    run_once(engine, min_bars=3)
    run_once(engine, min_bars=3)

    assert count_rows(engine, "live_risk") == 2          # latest score only
    assert count_rows(engine, "live_risk_history") == 4  # 2 coins x 2 runs


def test_risk_history_is_idempotent_for_the_same_run(engine):
    insert_recent_bars(engine)
    computed_at = datetime.now(timezone.utc)

    run_once(engine, min_bars=3, computed_at=computed_at)
    run_once(engine, min_bars=3, computed_at=computed_at)  # replay

    assert count_rows(engine, "live_risk_history") == 2
    with engine.connect() as connection:
        drivers = connection.execute(text("SELECT main_driver FROM live_risk")).scalars().all()
    assert all(drivers)


def test_old_risk_history_is_deleted(engine):
    insert_recent_bars(engine)
    now = datetime.now(timezone.utc)

    run_once(engine, min_bars=3, computed_at=now - timedelta(days=31))
    run_once(engine, min_bars=3, computed_at=now)

    assert count_rows(engine, "live_risk_history") == 2


def set_risk_level(engine, level):
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO live_risk (base_asset, name, risk_score, risk_level, main_driver, computed_at)
                VALUES ('SOL', 'Solana', 60, :level, 'drawdown', CURRENT_TIMESTAMP)
                ON CONFLICT (base_asset) DO UPDATE SET risk_level = EXCLUDED.risk_level
                """
            ),
            {"level": level},
        )


def alert_statuses(engine):
    with engine.connect() as connection:
        return connection.execute(text("SELECT status FROM risk_alert_log ORDER BY id")).scalars().all()


def test_a_risk_alert_is_sent_once(engine, monkeypatch):
    subjects = []

    def record(settings, subject, *bodies):
        subjects.append(subject)
        return "SENT"

    monkeypatch.setattr(risk_alerts, "send_email", record)

    set_risk_level(engine, "MEDIUM")
    assert risk_alerts.run_once(engine) == {"alerts": 0, "status": "NO_ALERTS"}
    set_risk_level(engine, "HIGH")
    assert risk_alerts.run_once(engine) == {"alerts": 1, "status": "SENT"}
    assert risk_alerts.run_once(engine) == {"alerts": 0, "status": "NO_ALERTS"}

    assert subjects == ["RiskCoin: 1 coin moved to higher risk"]
    assert alert_statuses(engine) == ["SENT"]


def test_a_failed_alert_is_retried_on_the_next_run(engine, monkeypatch):
    def broken(*args):
        raise OSError("SMTP server is down")

    set_risk_level(engine, "MEDIUM")
    risk_alerts.run_once(engine)
    set_risk_level(engine, "HIGH")

    monkeypatch.setattr(risk_alerts, "send_email", broken)
    with pytest.raises(OSError):
        risk_alerts.run_once(engine)

    monkeypatch.setattr(risk_alerts, "send_email", lambda *args: "SENT")
    assert risk_alerts.run_once(engine) == {"alerts": 1, "status": "SENT"}
    assert alert_statuses(engine) == ["FAILED", "SENT"]


def test_digest_is_skipped_before_the_first_dbt_run(engine):
    assert daily_digest.run_once(engine) == {"coins": 0, "status": "SKIPPED"}
