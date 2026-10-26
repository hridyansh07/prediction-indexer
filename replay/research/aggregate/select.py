"""Counting an opportunity once: greedy selection over conflicting episodes (spec §4).

Within one event and one episode kind, across lenses, episodes conflict when their
half-open intervals overlap and their leg sets intersect. Visit them best first and
select one when it conflicts with nothing selected so far.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from fractions import Fraction


def _descending(text):
    """Sort key putting larger exact values first and null last."""
    return (1, 0) if text is None else (0, -Fraction(text))


def priority(row, lens_order):
    """Execution, depth, net, duration (all descending), then lens order and episode id."""
    return (_descending(row["ref_executed_exact"]), _descending(row["quantity_exact"]),
            _descending(row["net_exact"]), -row["duration_ns"], lens_order[row["lens"]], row["episode_id"])


def select_episodes(rows, lens_order):
    """Set ``selected``, ``selection_rank`` and ``displaced_by`` on every episode row of one event."""
    order = {name: index for index, name in enumerate(lens_order)}
    by_kind = {}
    for row in rows:
        by_kind.setdefault(row["kind"], []).append(row)
    for kind in sorted(by_kind):
        _select_kind(by_kind[kind], order)


def _select_kind(rows, order):
    visited = sorted(rows, key=lambda row: priority(row, order))
    # Selected episodes sharing a leg are pairwise disjoint, so per leg they stay sorted
    # by start and by end, and the ones overlapping a candidate are contiguous.
    index = {}
    for rank, row in enumerate(visited, 1):
        row["selection_rank"] = rank
        start, end = row["start_ns"], row["end_ns"]
        keys = [k for k in row["legs_key"].split(",") if k]
        if end <= start or not keys:   # an empty interval consumes nothing
            row["selected"], row["displaced_by"] = True, None
            continue
        blocker = None
        for key in keys:
            starts, ends, ranks = index.get(key, ((), (), ()))
            at = bisect_right(ends, start)
            while at < len(starts) and starts[at] < end:
                if blocker is None or ranks[at] < blocker:
                    blocker = ranks[at]
                at += 1
        if blocker is not None:
            row["selected"], row["displaced_by"] = False, visited[blocker - 1]["episode_id"]
            continue
        row["selected"], row["displaced_by"] = True, None
        for key in keys:
            starts, ends, ranks = index.setdefault(key, ([], [], []))
            at = bisect_left(starts, start)
            starts.insert(at, start)
            ends.insert(at, end)
            ranks.insert(at, rank)
