import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from app import api_queries
from app.api import app, get_engine

SCORED_AT = "2026-12-20T12:00:00+00:00"


def coin(symbol, score, change):
    return {
        "base_asset": symbol, "coin_name": symbol.title(), "market_cap_tier": "mega", "price": 10.0,
        "return_24h": 0.01, "vol_24h": 0.5, "max_drawdown_24h": -0.02, "risk_score": score,
        "risk_level": "HIGH", "main_driver": "drawdown", "risk_rank": 1, "risk_score_24h_ago": None,
        "risk_level_24h_ago": None, "risk_change_24h": change, "risk_score_7d_ago": None,
        "risk_change_7d": None, "level_trend_24h": "NEW", "scored_at": SCORED_AT,
    }


COINS = {"SOL": coin("SOL", 70.0, 5.0), "BTC": coin("BTC", 55.0, -3.0)}
HOUR = {"hour_start": SCORED_AT, "price": 10.0, "vol_24h": 0.5, "max_drawdown_24h": -0.02,
        "risk_score": 70.0, "risk_level": "HIGH", "main_driver": "drawdown"}


@pytest.fixture
def calls():
    return []


@pytest.fixture
def client(monkeypatch, calls):
    def fake_watchlist(engine, **filters):
        calls.append(filters)
        return list(COINS.values())

    def fake_history(engine, symbol, hours):
        calls.append({"symbol": symbol, "hours": hours})
        return [HOUR] if symbol.upper() == "SOL" else []

    monkeypatch.setattr(api_queries, "get_health", lambda engine: {"scored_at": SCORED_AT, "coins": 2})
    monkeypatch.setattr(api_queries, "get_watchlist", fake_watchlist)
    monkeypatch.setattr(api_queries, "get_coin", lambda engine, symbol: COINS.get(symbol.upper()))
    monkeypatch.setattr(api_queries, "get_history", fake_history)
    monkeypatch.setattr(
        api_queries, "get_movers",
        lambda engine, window, limit: {"rising": [COINS["SOL"]], "falling": [COINS["BTC"]]},
    )
    app.dependency_overrides[get_engine] = lambda: None
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "scored_at": "2026-12-20T12:00:00Z", "coins": 2}


def test_database_errors_are_503_without_details(client, monkeypatch):
    def broken(engine):
        raise OperationalError("SELECT secret_sql", {}, Exception("host=10.0.0.1"))

    monkeypatch.setattr(api_queries, "get_health", broken)
    response = client.get("/health")
    assert response.status_code == 503
    assert "secret_sql" not in response.text and "10.0.0.1" not in response.text


def test_watchlist_uses_defaults_and_passes_filters(client, calls):
    response = client.get("/watchlist")
    assert response.status_code == 200
    assert [row["base_asset"] for row in response.json()] == ["SOL", "BTC"]
    assert response.json()[0]["risk_change_7d"] is None

    client.get("/watchlist?level=HIGH&tier=mega&limit=5&sort=change_24h")
    assert calls == [
        {"level": None, "tier": None, "limit": 20, "sort": "risk"},
        {"level": "HIGH", "tier": "mega", "limit": 5, "sort": "change_24h"},
    ]


def test_coin_symbol_is_case_insensitive(client):
    assert client.get("/coins/sol").json() == client.get("/coins/SOL").json()
    assert client.get("/coins/sol").json()["base_asset"] == "SOL"


def test_unknown_coin_is_404(client):
    assert client.get("/coins/NOPE").status_code == 404
    assert client.get("/coins/NOPE/history").status_code == 404


def test_history(client, calls):
    response = client.get("/coins/sol/history?hours=24")
    assert response.status_code == 200
    assert response.json()[0]["risk_score"] == 70.0
    assert calls == [{"symbol": "sol", "hours": 24}]
    # Scored, but the hourly table has no rows for it yet
    assert client.get("/coins/BTC/history").json() == []


def test_movers(client):
    body = client.get("/movers?window=7d&limit=1").json()
    assert body["rising"][0]["base_asset"] == "SOL"
    assert body["falling"][0]["base_asset"] == "BTC"


@pytest.mark.parametrize("url", [
    "/watchlist?level=SCARY", "/watchlist?tier=huge", "/watchlist?limit=0", "/watchlist?sort=name",
    "/coins/SOL/history?hours=0", "/coins/SOL/history?hours=721", "/movers?window=1h",
])
def test_invalid_parameters_are_422(client, url):
    assert client.get(url).status_code == 422
