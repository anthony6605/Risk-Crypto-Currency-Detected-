"""Batch: load CoinGecko's hourly price history for the tracked coins into Silver.

Per coin: watermark -> fetch -> Bronze -> check -> Silver -> move the watermark.
src/jobs/fill_bar_gaps.py reads the Silver files to repair holes in the stream. Risk is scored only
from the stream (src/risk/live_features.py), not here.
"""

import time

from src.config.coins import (
    get_tracked_coins,
)
from src.config.settings import (
    COINGECKO_HISTORY_BRONZE_DIR,
    HISTORY_SILVER_DIR,
    create_directories,
)
from src.database.connection import (
    get_engine,
)
from src.database.control import (
    close_abandoned_audits,
    finish_audit,
    get_watermark,
    start_audit,
    update_watermark,
)
from src.database.schema import (
    create_tables,
)
from src.history.checks import (
    validate_market_history,
)
from src.history.storage import (
    merge_into_silver,
    write_json,
)
from src.history.transform import (
    transform_market_history,
)
from src.history.windows import (
    compute_extraction_window,
    keep_new_rows,
)
from src.ingestion.coingecko import (
    CoinGeckoClient,
)

# CoinGecko's free Demo plan allows about 30 requests per minute.
# If an audit row ever shows "429 Too Many Requests", raise this.
REQUEST_DELAY_SECONDS = 2.5


def get_silver_history_path(coin_id):
    # One Silver file per coin, appended to on every run
    return HISTORY_SILVER_DIR / coin_id / "history.parquet"


def run_once(client=None):
    """Load new history for every tracked coin. Returns the coins that failed (after trying them all)."""

    create_directories()

    engine = get_engine()

    create_tables(
        engine
    )

    # Runs killed mid-way (Mac asleep, Ctrl+C) leave audit rows at RUNNING
    abandoned = close_abandoned_audits(
        engine
    )

    if abandoned:
        print(
            f"Closed {abandoned} abandoned audit row(s)."
        )

    print(
        "PostgreSQL connection ready."
    )

    print("Starting CoinGecko ingestion...")

    client = client or CoinGeckoClient()

    # The coin list lives in config/coins.yaml
    coins = get_tracked_coins(
        client
    )

    print(
        f"\nTracking {len(coins)} coins"
    )

    failed_coins = []

    # ==================================================
    # INCREMENTAL HISTORY EXTRACTION
    # ==================================================

    for index, coin_id in enumerate(coins):

        # Pause between coins to stay under the rate limit. This sits at the
        # top of the loop because the SKIPPED path below uses `continue`,
        # which would jump over a pause placed at the end.
        if index > 0:
            time.sleep(
                REQUEST_DELAY_SECONDS
            )

        print(
            f"\nProcessing historical data for {coin_id}..."
        )

        audit_id = start_audit(
            engine,
            coin_id,
        )

        try:

            # WATERMARK + EXTRACTION WINDOW

            watermark = get_watermark(
                engine,
                coin_id,
            )

            start, end = compute_extraction_window(
                watermark
            )

            print(
                f"[{coin_id}] watermark={watermark}  "
                f"window={start:%Y-%m-%d %H:%M} -> "
                f"{end:%Y-%m-%d %H:%M}"
            )

            # EXTRACT

            history_data = client.get_market_history_range(
                coin_id=coin_id,
                currency="usd",
                start=start,
                end=end,
            )

            # BRONZE

            bronze_history_path = write_json(
                data=history_data,
                directory=(
                    COINGECKO_HISTORY_BRONZE_DIR
                    / coin_id
                ),
                prefix="history",
            )

            print(
                f"Historical Bronze written: "
                f"{bronze_history_path}"
            )

            # TRANSFORM + QUALITY

            history_df = transform_market_history(
                data=history_data,
                coin_id=coin_id,
            )

            validate_market_history(
                history_df
            )

            rows_extracted = len(history_df)

            # KEEP ONLY ROWS NEWER THAN THE WATERMARK

            new_rows = keep_new_rows(
                history_df,
                watermark,
            )

            if new_rows.empty:

                finish_audit(
                    engine,
                    audit_id,
                    "SKIPPED",
                    rows_extracted,
                    0,
                )

                print(
                    f"[{coin_id}] no new rows"
                )

                continue

            # SILVER: APPEND + DE-DUPLICATE

            silver_history_path = get_silver_history_path(
                coin_id
            )

            rows_loaded = merge_into_silver(
                new_df=new_rows,
                silver_path=silver_history_path,
            )

            print(
                f"Historical Silver merged: "
                f"{silver_history_path}"
            )

            # MOVE THE WATERMARK ONLY AFTER SILVER IS WRITTEN

            new_watermark = (
                new_rows["timestamp"]
                .max()
                .to_pydatetime()
            )

            update_watermark(
                engine,
                coin_id,
                new_watermark,
            )

            finish_audit(
                engine,
                audit_id,
                "SUCCESS",
                rows_extracted,
                rows_loaded,
            )

            print(
                f"[{coin_id}] extracted={rows_extracted} "
                f"loaded={rows_loaded} "
                f"watermark -> {new_watermark}"
            )

        except Exception as exc:

            finish_audit(
                engine,
                audit_id,
                "FAILED",
                error_message=str(exc)[:2000],
            )

            failed_coins.append(
                coin_id
            )

            print(
                f"[{coin_id}] FAILED: {exc}"
            )

    if failed_coins:

        print(
            f"\nCoinGecko pipeline finished with failures: "
            f"{', '.join(failed_coins)} (see pipeline_audit)."
        )

    else:

        print(
            "\nCoinGecko pipeline completed successfully."
        )

    return failed_coins


def main():
    # Exit with an error code so whoever ran it (make backfill, run_pipeline.sh) can tell
    # that one or more coins failed
    if run_once():
        raise SystemExit(1)


if __name__ == "__main__":
    main()