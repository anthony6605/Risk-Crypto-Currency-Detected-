from datetime import datetime
from functools import lru_cache
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from app import api_queries
from src.database.connection import get_engine as create_app_engine

RiskLevel = Literal["LOW", "MEDIUM", "HIGH", "EXTREME"]
Tier = Literal["mega", "large", "mid", "small", "unranked"]

app = FastAPI(
    title="RiskCoin API",
    description=(
        "Read-only risk watchlist for the top 100 coins. Risk scores rank coins against each other "
        "and are not financial advice."
    ),
)


class Health(BaseModel):
    status: str
    scored_at: datetime | None
    coins: int


class WatchlistCoin(BaseModel):
    base_asset: str
    coin_name: str
    market_cap_tier: str
    price: float | None
    return_24h: float | None
    vol_24h: float | None
    max_drawdown_24h: float | None
    risk_score: float
    risk_level: str
    main_driver: str | None  # where the coin stands out most vs other coins
    risk_rank: int
    risk_score_24h_ago: float | None
    risk_level_24h_ago: str | None
    risk_change_24h: float | None
    risk_score_7d_ago: float | None
    risk_change_7d: float | None
    level_trend_24h: str
    scored_at: datetime


class RiskHour(BaseModel):
    hour_start: datetime
    price: float | None
    vol_24h: float | None
    max_drawdown_24h: float | None
    risk_score: float
    risk_level: str
    main_driver: str | None


class Movers(BaseModel):
    rising: list[WatchlistCoin]
    falling: list[WatchlistCoin]


@lru_cache  # one connection pool for the whole app, not one per request
def get_engine():
    return create_app_engine()


Database = Annotated[Engine, Depends(get_engine)]


@app.exception_handler(SQLAlchemyError)
def database_unavailable(request, exc):
    # The details stay in the server log: they can include the host and the SQL
    print(f"Database error on {request.url.path}: {exc}")
    return JSONResponse(
        status_code=503,
        content={"detail": "The database or the watchlist isn't available. Has dbt run (make dbt-build)?"},
    )


@app.get("/health")
def health(engine: Database) -> Health:
    return Health(status="ok", **api_queries.get_health(engine))


@app.get("/watchlist")
def watchlist(
    engine: Database,
    level: RiskLevel | None = None,
    tier: Tier | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 20,
    sort: Literal["risk", "change_24h"] = "risk",
) -> list[WatchlistCoin]:
    return api_queries.get_watchlist(engine, level=level, tier=tier, limit=limit, sort=sort)


@app.get("/coins/{symbol}")
def coin(symbol: str, engine: Database) -> WatchlistCoin:
    row = api_queries.get_coin(engine, symbol)
    if row is None:
        raise HTTPException(status_code=404, detail=f"No risk score for {symbol.upper()}")
    return row


@app.get("/coins/{symbol}/history")
def coin_history(
    symbol: str, engine: Database, hours: Annotated[int, Query(ge=1, le=720)] = 168
) -> list[RiskHour]:
    rows = api_queries.get_history(engine, symbol, hours)
    # A scored coin can have no hourly rows yet; a coin with neither is unknown
    if not rows and api_queries.get_coin(engine, symbol) is None:
        raise HTTPException(status_code=404, detail=f"No risk history for {symbol.upper()}")
    return rows


@app.get("/movers")
def movers(
    engine: Database,
    window: Literal["24h", "7d"] = "24h",
    limit: Annotated[int, Query(ge=1, le=50)] = 5,
) -> Movers:
    return api_queries.get_movers(engine, window, limit)
