"""Find holes in a coin's 1-minute bars, and pick the history that fills them. No I/O."""

from datetime import timedelta

import pandas as pd


def find_gaps(bar_starts, start, end, min_gap: timedelta):
    """
    Return (gap_start, gap_end) pairs between `start` and `end` longer than `min_gap`.
    The time before the first bar counts: that is how a brand new coin gets its history.
    """
    if start >= end:
        return []

    inside = sorted(t for t in bar_starts if start < t < end)
    edges = [start, *inside, end]
    return [(a, b) for a, b in zip(edges, edges[1:]) if b - a > min_gap]


def points_in_gaps(points: pd.DataFrame, gaps):
    """Keep valid prices strictly inside a gap. points: timestamp (UTC), price."""
    keep = pd.Series(False, index=points.index)
    for gap_start, gap_end in gaps:
        keep |= (points["timestamp"] > gap_start) & (points["timestamp"] < gap_end)
    return points[keep & (points["price"] > 0)]
