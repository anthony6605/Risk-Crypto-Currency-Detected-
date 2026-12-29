import pandas as pd

from app.dashboard import (
    DBT_BEHIND_AFTER_S,
    LEVELS,
    PRICE_STALE_AFTER_S,
    filter_coins,
    format_change,
    format_lag,
    pipeline_status,
    top_movers,
)


def health(**overrides):
    row = {"price_lag_s": 300.0, "risk_lag_s": 120.0, "coins_tracked": 100, "coins_scored": 40,
           "best_bars_24h": 144, "rejected_1h": 2, "failed_1h": 0,
           "has_bars": True, "dbt_built": True, "dbt_behind_s": 3000.0}
    row.update(overrides)
    return pd.Series(row)


def test_fresh_data_is_healthy():
    assert pipeline_status(health())[0] == "ok"


def test_no_scores_yet_is_warming_up_not_an_error():
    assert pipeline_status(health(coins_scored=0))[0] == "warming"


def test_stale_prices_need_attention():
    state, message = pipeline_status(health(price_lag_s=PRICE_STALE_AFTER_S + 60))
    assert state == "attention"
    assert "newest price" in message


def test_missing_data_and_failed_runs_need_attention():
    assert pipeline_status(health(price_lag_s=float("nan")))[0] == "attention"
    assert pipeline_status(health(risk_lag_s=None))[0] == "attention"
    assert pipeline_status(health(failed_1h=1))[0] == "attention"


def test_dbt_up_to_date_is_healthy():
    # hourly_dbt runs at :10, so the newest hour is normally up to about 70 minutes behind the bars
    assert pipeline_status(health(dbt_behind_s=70 * 60))[0] == "ok"


def test_dbt_more_than_2_hours_behind_the_prices_needs_attention():
    state, message = pipeline_status(health(dbt_behind_s=DBT_BEHIND_AFTER_S + 60))
    assert state == "attention"
    assert "dbt tables are 2.0 h behind the prices" in message
    assert "newest price" not in message


def test_a_stopped_stream_only_gives_the_price_warning():
    # The stream stopped hours ago, but dbt has built every hour of the bars that exist
    state, message = pipeline_status(health(price_lag_s=5 * 3600, dbt_behind_s=40 * 60))
    assert state == "attention"
    assert "newest price" in message
    assert "dbt" not in message


def test_empty_dbt_tables_need_attention_once_there_are_bars():
    state, message = pipeline_status(health(dbt_built=False, dbt_behind_s=float("nan")))
    assert state == "attention"
    assert "dbt tables are empty" in message
    # Before the first bar there is nothing for dbt to build: only the price warning
    _, message = pipeline_status(health(price_lag_s=float("nan"), has_bars=False, dbt_built=False,
                                        dbt_behind_s=float("nan")))
    assert "dbt" not in message


def test_freshness_is_shown_in_minutes():
    assert format_lag(30) == "under 1 min"
    assert format_lag(9 * 60) == "9 min"
    assert format_lag(3 * 3600) == "3.0 h"
    assert format_lag(None) == "no data"


def coins():
    return pd.DataFrame({
        "base_asset": ["SOL", "BTC", "PEPE", "NEW"],
        "name": ["Solana", "Bitcoin", "Pepe", "New Coin"],
        "risk_level": ["EXTREME", "LOW", "HIGH", "HIGH"],
        "risk_change_24h": [5.0, -3.0, 12.0, float("nan")],
    })


def test_risk_change_shows_its_direction():
    assert format_change(5) == "▲ +5.0"
    assert format_change(-3.25) == "▼ -3.2"
    assert format_change(0) == "0.0"
    assert format_change(float("nan")) == "n/a"
    assert format_change(None) == "n/a"


def test_movers_are_split_by_direction_and_sorted_by_size():
    assert list(top_movers(coins(), rising=True)["base_asset"]) == ["PEPE", "SOL"]
    assert list(top_movers(coins(), rising=True, count=1)["base_asset"]) == ["PEPE"]
    assert list(top_movers(coins(), rising=False)["base_asset"]) == ["BTC"]


def test_filters_match_level_and_symbol_or_name():
    assert len(filter_coins(coins(), LEVELS, "")) == 4
    assert list(filter_coins(coins(), ["HIGH"], "")["base_asset"]) == ["PEPE", "NEW"]
    assert list(filter_coins(coins(), LEVELS, "bitc")["base_asset"]) == ["BTC"]
    assert list(filter_coins(coins(), LEVELS, "sol")["base_asset"]) == ["SOL"]
