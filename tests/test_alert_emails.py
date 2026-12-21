import pandas as pd

from src.alerts.emails import DISCLAIMER, DRIVER_LABELS, build_alert_email, build_digest_email
from src.risk.live_features import WEIGHTS

ALERTS = [
    {"base_asset": "SOL", "coin_name": "Solana", "old_level": "MEDIUM", "new_level": "HIGH",
     "risk_score": 61.24, "main_driver": "drawdown"},
    {"base_asset": "PEPE", "coin_name": "Pepe <b>", "old_level": "HIGH", "new_level": "EXTREME",
     "risk_score": 88.0, "main_driver": "vol_1h"},
]


def watchlist():
    rows = [
        ("AAA", 90.0, "EXTREME", "vol_24h", 30.0),
        ("BBB", 60.0, "HIGH", "abs_return", -5.0),
        ("CCC", 40.0, "MEDIUM", "drawdown", None),  # no score 24h ago
        ("DDD", 10.0, "LOW", "vol_1h", 0.0),
    ]
    frame = pd.DataFrame(rows, columns=["base_asset", "risk_score", "risk_level", "main_driver",
                                        "risk_change_24h"])
    return frame.assign(coin_name=frame["base_asset"] + " coin")


def section(text, title):
    return text.split(title)[1].split("\n\n")[1]


def test_subject_counts_the_coins(now):
    assert build_alert_email(ALERTS, now)[0] == "RiskCoin: 2 coins moved to higher risk"
    assert build_alert_email(ALERTS[:1], now)[0] == "RiskCoin: 1 coin moved to higher risk"


def test_alert_email_explains_every_coin_in_plain_words(now):
    _, text, html = build_alert_email(ALERTS, now)
    for body in (text, html):
        assert "SOL" in body and "PEPE" in body
        assert "MEDIUM → HIGH" in body
        assert "sharp drop from its high" in body
        assert "large swings in the last hour" in body
        assert "where the coin stands out most vs other coins" in body
        assert "vol_1h" not in body
        assert DISCLAIMER in body
    assert text.index("PEPE") < text.index("SOL")  # riskiest first
    assert "<b>" not in html                       # names are escaped


def test_every_driver_has_a_label():
    assert set(DRIVER_LABELS) == set(WEIGHTS)


def test_digest_lists_the_riskiest_coins_and_the_movers(now):
    subject, text, html = build_digest_email(watchlist(), now, top_n=2, movers_n=5)
    assert subject == "RiskCoin daily digest: 2 coins at high risk"

    riskiest = section(text, "Riskiest coins")
    assert "AAA" in riskiest and "BBB" in riskiest and "CCC" not in riskiest

    rising, falling = section(text, "Rising risk (24h)"), section(text, "Falling risk (24h)")
    assert "+30.0" in rising and "BBB" not in rising
    assert "-5.0" in falling and "AAA" not in falling
    assert "CCC" not in rising + falling and "DDD" not in rising + falling
    assert DISCLAIMER in text and DISCLAIMER in html


def test_digest_works_before_any_coin_can_be_compared(now):
    frame = watchlist().assign(risk_change_24h=None)
    _, text, _ = build_digest_email(frame, now, top_n=10, movers_n=5)
    assert section(text, "Rising risk (24h)") == "None"
