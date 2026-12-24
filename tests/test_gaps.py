from datetime import timedelta

import pandas as pd

from src.pipeline.gaps import find_gaps, points_in_gaps

HOUR = timedelta(hours=1)


def test_regular_polling_has_no_gaps(now):
    bars = [now - timedelta(minutes=10 * i) for i in range(1, 145)]
    assert find_gaps(bars, now - timedelta(hours=24), now, HOUR) == []


def test_a_sleeping_laptop_leaves_one_gap(now):
    before, after = now - timedelta(hours=8), now - timedelta(hours=2)
    bars = [before, before - timedelta(minutes=10), after]
    assert find_gaps(bars, before - timedelta(minutes=20), now - HOUR, HOUR) == [(before, after)]


def test_a_new_coin_is_missing_everything_before_its_first_bar(now):
    start = now - timedelta(hours=24)
    assert find_gaps([now], start, now, HOUR) == [(start, now)]


def test_only_valid_prices_inside_a_gap_are_kept(now):
    points = pd.DataFrame({
        "timestamp": pd.to_datetime([now - 2 * HOUR, now - HOUR, now - HOUR / 2, now, now - HOUR / 3]),
        "price": [1.0, 2.0, 0.0, 4.0, None],
    })
    assert points_in_gaps(points, [(now - 2 * HOUR, now)])["price"].tolist() == [2.0]
