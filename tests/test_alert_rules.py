from datetime import timedelta

import pandas as pd

from src.alerts.rules import find_level_increases, next_state

COOLDOWN = timedelta(hours=6)
STATE_COLUMNS = ["base_asset", "last_level", "last_alerted_level", "last_alerted_at"]


def coin(level, base="SOL"):
    return pd.DataFrame([{
        "base_asset": base, "coin_name": "Solana", "risk_score": 60.0,
        "risk_level": level, "main_driver": "drawdown",
    }])


def run(level, state, now):
    """One alert run: returns the alerts and the state the next run starts from."""
    current = coin(level)
    alerts = find_level_increases(current, state, now, "HIGH", COOLDOWN)
    return alerts, pd.DataFrame(next_state(current, state, alerts, now))


def run_levels(now, *steps):
    """Runs (hours, level) steps in order and returns the alerted level of each, or None."""
    state = pd.DataFrame(columns=STATE_COLUMNS)
    results = []
    for hours, level in steps:
        alerts, state = run(level, state, now + timedelta(hours=hours))
        results.append(alerts[0]["new_level"] if alerts else None)
    return results


def test_first_time_seen_is_recorded_without_an_alert(now):
    alerts, state = run("EXTREME", pd.DataFrame(columns=STATE_COLUMNS), now)
    assert alerts == []
    assert state.loc[0, "last_level"] == "EXTREME"
    assert state.loc[0, "last_alerted_at"] is None


def test_medium_to_high_alerts(now):
    _, state = run("MEDIUM", pd.DataFrame(columns=STATE_COLUMNS), now)
    alerts, state = run("HIGH", state, now)
    assert alerts == [{
        "base_asset": "SOL", "coin_name": "Solana", "old_level": "MEDIUM", "new_level": "HIGH",
        "risk_score": 60.0, "main_driver": "drawdown",
    }]
    assert state.loc[0, "last_alerted_level"] == "HIGH"


def test_low_to_medium_is_below_the_minimum_level(now):
    assert run_levels(now, (0, "LOW"), (1, "MEDIUM")) == [None, None]


def test_unchanged_level_does_not_alert_again(now):
    assert run_levels(now, (0, "MEDIUM"), (1, "HIGH"), (20, "HIGH")) == [None, "HIGH", None]


def test_higher_level_alerts_within_the_cooldown(now):
    assert run_levels(now, (0, "MEDIUM"), (1, "HIGH"), (2, "EXTREME")) == [None, "HIGH", "EXTREME"]


def test_same_level_again_within_the_cooldown_does_not_alert(now):
    steps = [(0, "MEDIUM"), (1, "HIGH"), (2, "MEDIUM"), (3, "HIGH")]
    assert run_levels(now, *steps) == [None, "HIGH", None, None]


def test_same_level_again_after_the_cooldown_alerts(now):
    steps = [(0, "MEDIUM"), (1, "HIGH"), (2, "MEDIUM"), (7, "HIGH")]
    assert run_levels(now, *steps) == [None, "HIGH", None, "HIGH"]


def test_state_read_from_the_database_with_missing_values_works(now):
    # pandas reads NULL as NaN / NaT, not None
    state = pd.DataFrame([
        {"base_asset": "SOL", "last_level": "MEDIUM", "last_alerted_level": float("nan"),
         "last_alerted_at": pd.NaT},
    ])
    alerts, new_state = run("HIGH", state, now)
    assert len(alerts) == 1
    _, quiet_state = run("MEDIUM", state, now)
    assert quiet_state.loc[0, "last_alerted_at"] is None
