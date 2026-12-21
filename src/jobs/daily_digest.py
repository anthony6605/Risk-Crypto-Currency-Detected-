from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

from src.alerts.emails import build_digest_email
from src.alerts.sender import SmtpSettings, send_email
from src.database.connection import get_engine
from src.database.control import close_abandoned_audits, finish_audit, start_audit
from src.database.schema import create_tables
from src.jobs.risk_alerts import load_config

PIPELINE_NAME = "risk_digest"

MART_EXISTS = text("SELECT to_regclass('marts.mart_trader_watchlist') IS NOT NULL")

READ_WATCHLIST = text(
    """
    SELECT base_asset, coin_name, risk_score, risk_level, main_driver, risk_change_24h, scored_at
    FROM marts.mart_trader_watchlist
    """
)

INSERT_LOG = text(
    "INSERT INTO risk_alert_log (alert_type, status, sent_at) VALUES ('DIGEST', :status, :sent_at)"
)


def log_digest(engine, status):
    with engine.begin() as connection:
        connection.execute(INSERT_LOG, {"status": status, "sent_at": datetime.now(timezone.utc)})


def run_once(engine, settings=None):
    """Email the daily watchlist summary. Returns {"coins": count, "status": ...}."""
    close_abandoned_audits(engine, pipeline_name=PIPELINE_NAME)
    audit_id = start_audit(engine, coin_id=None, pipeline_name=PIPELINE_NAME)

    def skip(reason):
        finish_audit(engine, audit_id, "SKIPPED", error_message=reason)
        print(f"Daily digest skipped: {reason}")
        return {"coins": 0, "status": "SKIPPED"}

    try:
        config = load_config()["digest"]
        with engine.connect() as connection:
            if not connection.execute(MART_EXISTS).scalar_one():
                return skip("marts.mart_trader_watchlist doesn't exist yet. Run: make dbt-build")
            watchlist = pd.read_sql(READ_WATCHLIST, connection)
        if watchlist.empty:
            return skip("no coin has a risk score yet")

        email = build_digest_email(
            watchlist, watchlist["scored_at"].max(), top_n=config["top_n"], movers_n=config["movers_n"]
        )
        try:
            status = send_email(settings or SmtpSettings.from_env(), *email)
        except Exception:
            log_digest(engine, "FAILED")
            raise

        log_digest(engine, status)
        finish_audit(engine, audit_id, "SUCCESS", rows_extracted=len(watchlist), rows_loaded=len(watchlist))
        print(f"Daily digest: {len(watchlist)} coins ({status}).")
        return {"coins": len(watchlist), "status": status}

    except Exception as exc:
        finish_audit(engine, audit_id, "FAILED", error_message=str(exc)[:2000])
        print(f"Daily digest FAILED: {exc}")
        raise


def main():
    engine = get_engine()
    create_tables(engine)
    try:
        run_once(engine)
    except Exception:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
