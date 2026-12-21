from html import escape

import pandas as pd

LEVELS = ["EXTREME", "HIGH", "MEDIUM", "LOW"]

DRIVER_LABELS = {
    "vol_24h": "large swings over 24h",
    "vol_1h": "large swings in the last hour",
    "drawdown": "sharp drop from its high",
    "abs_return": "big 24h price move",
}
DRIVER_NOTE = "Main driver: where the coin stands out most vs other coins."
DISCLAIMER = "Risk scores rank coins against each other and are not financial advice."


def driver_label(driver):
    return DRIVER_LABELS.get(driver, "n/a")


def _coin(row):
    return f"{row['base_asset']} ({row['coin_name']})"


def _count(number):
    return f"{number} coin{'' if number == 1 else 's'}"


def _text_table(headers, rows):
    widths = [max(len(row[i]) for row in [headers, *rows]) for i in range(len(headers))]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip()
        for row in [headers, *rows]
    )


def _html_table(headers, rows):
    style = 'style="padding:4px 12px 4px 0;text-align:left"'
    head = "".join(f"<th {style}>{escape(cell)}</th>" for cell in headers)
    body = "".join(
        "<tr>" + "".join(f"<td {style}>{escape(cell)}</td>" for cell in row) + "</tr>" for row in rows
    )
    return f'<table style="border-collapse:collapse"><tr>{head}</tr>{body}</table>'


def _render(intro, sections):
    """sections: (title, headers, rows). Returns the same content as (text, html)."""
    text, html = [intro], [f"<p>{escape(intro)}</p>"]
    for title, headers, rows in sections:
        if title:
            text.append(title)
            html.append(f"<h3>{escape(title)}</h3>")
        text.append(_text_table(headers, rows) if rows else "None")
        html.append(_html_table(headers, rows) if rows else "<p>None</p>")
    for line in (DRIVER_NOTE, DISCLAIMER):
        text.append(line)
        html.append(f"<p><small>{escape(line)}</small></p>")
    return "\n\n".join(text) + "\n", "<html><body>" + "".join(html) + "</body></html>"


def build_alert_email(alerts, as_of):
    """One email for all alerts of a run. Returns (subject, text_body, html_body)."""
    moved = f"{_count(len(alerts))} moved to higher risk"
    ordered = sorted(alerts, key=lambda alert: alert["risk_score"], reverse=True)
    rows = [
        [
            _coin(alert),
            f"{alert['old_level']} → {alert['new_level']}",
            f"{alert['risk_score']:.1f}",
            driver_label(alert["main_driver"]),
        ]
        for alert in ordered
    ]
    text, html = _render(
        f"{moved} as of {as_of:%Y-%m-%d %H:%M} UTC.",
        [(None, ["Coin", "Risk level", "Score", "Main driver"], rows)],
    )
    return f"RiskCoin: {moved}", text, html


def build_digest_email(watchlist, as_of, top_n, movers_n):
    """The daily summary of mart_trader_watchlist. Returns (subject, text_body, html_body)."""
    counts = watchlist["risk_level"].value_counts()
    high_risk = int(counts.get("HIGH", 0) + counts.get("EXTREME", 0))

    riskiest = watchlist.sort_values("risk_score", ascending=False).head(top_n)
    change = pd.to_numeric(watchlist["risk_change_24h"])  # missing for coins without a score 24h ago
    risers = watchlist[change > 0].sort_values("risk_change_24h", ascending=False).head(movers_n)
    fallers = watchlist[change < 0].sort_values("risk_change_24h").head(movers_n)

    def risk_rows(coins):
        return [
            [_coin(row), row["risk_level"], f"{row['risk_score']:.1f}", driver_label(row["main_driver"])]
            for row in coins.to_dict(orient="records")
        ]

    def mover_rows(coins):
        return [
            [_coin(row), f"{row['risk_change_24h']:+.1f}", f"{row['risk_score']:.1f}", row["risk_level"]]
            for row in coins.to_dict(orient="records")
        ]

    mover_headers = ["Coin", "24h change", "Score", "Risk level"]
    text, html = _render(
        f"{_count(len(watchlist))} scored as of {as_of:%Y-%m-%d %H:%M} UTC.",
        [
            ("Coins by risk level", ["Risk level", "Coins"],
             [[level, str(int(counts.get(level, 0)))] for level in LEVELS]),
            ("Riskiest coins", ["Coin", "Risk level", "Score", "Main driver"], risk_rows(riskiest)),
            ("Rising risk (24h)", mover_headers, mover_rows(risers)),
            ("Falling risk (24h)", mover_headers, mover_rows(fallers)),
        ],
    )
    return f"RiskCoin daily digest: {_count(high_risk)} at high risk", text, html
