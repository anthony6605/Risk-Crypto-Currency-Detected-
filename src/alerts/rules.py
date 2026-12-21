import pandas as pd

LEVEL_RANK = {"LOW": 1, "MEDIUM": 2, "HIGH": 3, "EXTREME": 4}


def _by_coin(state):
    """State rows as {base_asset: row}, with missing database values as None."""
    return {
        row["base_asset"]: {key: None if pd.isna(value) else value for key, value in row.items()}
        for row in state.to_dict(orient="records")
    }


def find_level_increases(current, state, now, min_level, cooldown):
    """Coins whose risk level rose to min_level or higher since the last run.

    current: base_asset, coin_name, risk_score, risk_level, main_driver
    state:   base_asset, last_level, last_alerted_level, last_alerted_at
    """
    previous = _by_coin(state)
    alerts = []

    for coin in current.to_dict(orient="records"):
        before = previous.get(coin["base_asset"])
        if before is None:
            continue  # first time seen: only record it, or the first run would flood the inbox

        new_rank = LEVEL_RANK[coin["risk_level"]]
        if new_rank <= LEVEL_RANK[before["last_level"]] or new_rank < LEVEL_RANK[min_level]:
            continue

        # A coin hovering around a threshold would alert every few minutes without this
        in_cooldown = before["last_alerted_at"] is not None and now - before["last_alerted_at"] < cooldown
        if in_cooldown and new_rank <= LEVEL_RANK[before["last_alerted_level"]]:
            continue

        alerts.append(
            {
                "base_asset": coin["base_asset"],
                "coin_name": coin["coin_name"],
                "old_level": before["last_level"],
                "new_level": coin["risk_level"],
                "risk_score": coin["risk_score"],
                "main_driver": coin["main_driver"],
            }
        )

    return alerts


def next_state(current, state, alerts, now):
    """The state rows to save: every coin's current level, plus its newest alert."""
    previous = _by_coin(state)
    alerted = {alert["base_asset"] for alert in alerts}
    rows = []

    for coin in current.to_dict(orient="records"):
        before = previous.get(coin["base_asset"], {})
        is_alerted = coin["base_asset"] in alerted
        rows.append(
            {
                "base_asset": coin["base_asset"],
                "last_level": coin["risk_level"],
                "last_alerted_level": coin["risk_level"] if is_alerted else before.get("last_alerted_level"),
                "last_alerted_at": now if is_alerted else before.get("last_alerted_at"),
                "updated_at": now,
            }
        )

    return rows
