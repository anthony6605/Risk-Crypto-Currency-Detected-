import argparse
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import yaml
from sqlalchemy import text

from src.alerts.emails import build_alert_email
from src.alerts.rules import find_level_increases, next_state
from src.alerts.sender import SmtpSettings, send_email
from src.database.connection import get_engine
from src.database.control import close_abandoned_audits, finish_audit, start_audit
from src.database.schema import create_tables

PIPELINE_NAME = "risk_alerts"
CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "alerts.yaml"

READ_CURRENT = text(
    """
    SELECT
        r.base_asset,
        COALESCE(c.name, r.name, r.base_asset) AS coin_name,
        r.risk_score,
        r.risk_level,
        r.main_driver,
        r.computed_at
    FROM live_risk r
    LEFT JOIN coin_catalog c ON c.symbol = LOWER(r.base_asset)
    """
)

READ_STATE = text("SELECT base_asset, last_level, last_alerted_level, last_alerted_at FROM risk_alert_state")

UPSERT_STATE = text(
    """
    INSERT INTO risk_alert_state (base_asset, last_level, last_alerted_level, last_alerted_at, updated_at)
    VALUES (:base_asset, :last_level, :last_alerted_level, :last_alerted_at, :updated_at)
    ON CONFLICT (base_asset) DO UPDATE SET
        last_level = EXCLUDED.last_level,
        last_alerted_level = EXCLUDED.last_alerted_level,
        last_alerted_at = EXCLUDED.last_alerted_at,
        updated_at = EXCLUDED.updated_at
    """
)

INSERT_LOG = text(
    """
    INSERT INTO risk_alert_log (alert_type, base_asset, old_level, new_level, risk_score, status, sent_at)
    VALUES ('LEVEL_UP', :base_asset, :old_level, :new_level, :risk_score, :status, :sent_at)
    """
)


def load_config(path=CONFIG_PATH):
    with open(path) as f:
        return yaml.safe_load(f)


def save_results(engine, state_rows, alerts, status, now):
    log_rows = [{**alert, "status": status, "sent_at": now} for alert in alerts]
    with engine.begin() as connection:
        if state_rows:
            connection.execute(UPSERT_STATE, state_rows)
        if log_rows:
            connection.execute(INSERT_LOG, log_rows)


def run_once(engine, settings=None, now=None):
    """Email the coins that rose to a high risk level. Returns {"alerts": count, "status": ...}."""
    close_abandoned_audits(engine, pipeline_name=PIPELINE_NAME)
    audit_id = start_audit(engine, coin_id=None, pipeline_name=PIPELINE_NAME)
    now = now or datetime.now(timezone.utc)

    try:
        config = load_config()
        with engine.connect() as connection:
            current = pd.read_sql(READ_CURRENT, connection)
            state = pd.read_sql(READ_STATE, connection)

        alerts = find_level_increases(
            current, state, now, config["min_level"], timedelta(hours=config["cooldown_hours"])
        )

        status = "NO_ALERTS"
        if alerts:
            try:
                email = build_alert_email(alerts, as_of=current["computed_at"].max())
                status = send_email(settings or SmtpSettings.from_env(), *email)
            except Exception:
                # Leave the failed coins' state alone: the next run sees the same rise and retries
                failed = [alert["base_asset"] for alert in alerts]
                others = current[~current["base_asset"].isin(failed)]
                save_results(engine, next_state(others, state, [], now), alerts, "FAILED", now)
                raise

        save_results(engine, next_state(current, state, alerts, now), alerts, status, now)
        finish_audit(engine, audit_id, "SUCCESS", rows_extracted=len(current), rows_loaded=len(alerts))
        print(f"Risk alerts: {len(alerts)} from {len(current)} scored coins ({status}).")
        return {"alerts": len(alerts), "status": status}

    except Exception as exc:
        finish_audit(engine, audit_id, "FAILED", error_message=str(exc)[:2000])
        print(f"Risk alerts FAILED: {exc}")
        raise


def main():
    parser = argparse.ArgumentParser(description="Email the coins that rose to a high risk level")
    parser.add_argument("--every", type=int, default=None, help="Repeat every N seconds")
    args = parser.parse_args()

    engine = get_engine()
    create_tables(engine)

    while True:
        try:
            run_once(engine)
        except Exception:
            if args.every is None:
                raise SystemExit(1)
        if args.every is None:
            break
        time.sleep(args.every)


if __name__ == "__main__":
    main()
