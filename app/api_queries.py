"""Read-only SQL for the API, on the dbt marts. Every value is a bound parameter."""
from sqlalchemy import text

WATCHLIST_COLUMNS = """
    base_asset, coin_name, market_cap_tier, price, return_24h, vol_24h, max_drawdown_24h,
    risk_score, risk_level, main_driver, risk_rank, risk_score_24h_ago, risk_level_24h_ago,
    risk_change_24h, risk_score_7d_ago, risk_change_7d, level_trend_24h, scored_at
"""

# Column names can't be bound parameters, so requests only ever pick one of these
SORT_ORDERS = {
    "risk": "risk_score DESC, base_asset",
    "change_24h": "risk_change_24h DESC NULLS LAST, base_asset",
}
CHANGE_COLUMNS = {"24h": "risk_change_24h", "7d": "risk_change_7d"}


def _rows(engine, sql, **params):
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(text(sql), params).mappings()]


def get_health(engine):
    sql = "SELECT MAX(scored_at) AS scored_at, COUNT(*) AS coins FROM marts.mart_trader_watchlist"
    return _rows(engine, sql)[0]


def get_watchlist(engine, level=None, tier=None, limit=20, sort="risk"):
    filters, params = [], {"limit": limit}
    if level:
        filters.append("risk_level = :level")
        params["level"] = level
    if tier:
        filters.append("market_cap_tier = :tier")
        params["tier"] = tier
    where = f"WHERE {' AND '.join(filters)}" if filters else ""
    return _rows(
        engine,
        f"""
        SELECT {WATCHLIST_COLUMNS}
        FROM marts.mart_trader_watchlist
        {where}
        ORDER BY {SORT_ORDERS[sort]}
        LIMIT :limit
        """,
        **params,
    )


def get_coin(engine, symbol):
    """One watchlist row, or None when the coin isn't scored right now."""
    rows = _rows(
        engine,
        f"SELECT {WATCHLIST_COLUMNS} FROM marts.mart_trader_watchlist WHERE base_asset = UPPER(:symbol)",
        symbol=symbol,
    )
    return rows[0] if rows else None


def get_history(engine, symbol, hours):
    return _rows(
        engine,
        """
        SELECT hour_start, price, vol_24h, max_drawdown_24h, risk_score, risk_level, main_driver
        FROM marts.fct_coin_risk_hourly
        WHERE base_asset = UPPER(:symbol)
          AND hour_start >= CURRENT_TIMESTAMP - make_interval(hours => :hours)
        ORDER BY hour_start
        """,
        symbol=symbol,
        hours=hours,
    )


def get_movers(engine, window, limit):
    change = CHANGE_COLUMNS[window]

    def ranked(condition, order):
        return _rows(
            engine,
            f"""
            SELECT {WATCHLIST_COLUMNS}
            FROM marts.mart_trader_watchlist
            WHERE {change} {condition}
            ORDER BY {change} {order}, base_asset
            LIMIT :limit
            """,
            limit=limit,
        )

    return {"rising": ranked("> 0", "DESC"), "falling": ranked("< 0", "ASC")}
