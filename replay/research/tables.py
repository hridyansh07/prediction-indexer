"""Per-event facts the event index needs: episode rows and the ``events.json`` document (spec §3.3).

Corpus aggregates (Parquet tables, summaries, reports) are not built here; they live
in the separate aggregate pipeline (docs/specs/RESEARCH_EVENT_SHOWCASE_V1.md §9).
"""

from __future__ import annotations

from collections import defaultdict
from fractions import Fraction


def _metric(item, name):
    for metric in item["metrics"]:
        if metric["name"] == name:
            return metric
    return None


def leg_keys(item):
    return {(leg["instrument"], leg["orientation"]) for leg in item["detail"]["legs"]}


def overlap_links(items):
    """``(shares_leg_with, group)`` per item: overlapping episodes that buy a common leg.

    ``group`` labels the connected components of that relation, so counting
    distinct groups deduplicates routes that walk one book side at once.
    """
    parent = list(range(len(items)))

    def find(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    shares = [0] * len(items)
    order = sorted(range(len(items)), key=lambda i: (int(items[i]["start_ns"]), i))
    active, keys = [], [leg_keys(item) for item in items]
    for i in order:
        start, end = int(items[i]["start_ns"]), int(items[i]["end_ns"])
        active = [j for j in active if int(items[j]["end_ns"]) > start]
        for j in active:
            if start < int(items[j]["end_ns"]) and int(items[j]["start_ns"]) < end and keys[i] & keys[j]:
                shares[i] += 1
                shares[j] += 1
                parent[find(i)] = find(j)
        active.append(i)
    roots, groups = {}, []
    for i in range(len(items)):
        groups.append(roots.setdefault(find(i), len(roots)))
    return shares, groups


def episode_rows(bundle_id, lens, items, *, books, capture_end_ns, game):
    """Rows for ``episodes.parquet``; links are computed per episode kind."""
    rows = []
    by_kind = defaultdict(list)
    for item in items:
        by_kind[item["detail"]["kind"]].append(item)
    for kind in sorted(by_kind):
        kind_items = by_kind[kind]
        shares, groups = overlap_links(kind_items)
        for item, share, group in zip(kind_items, shares, groups):
            start, end = int(item["start_ns"]), int(item["end_ns"])
            net, quantity = _metric(item, "net"), _metric(item, "quantity")
            legs = item["detail"]["legs"]
            venues = sorted({leg["instrument"].split(":", 1)[0] for leg in legs})
            types = sorted({books[b]["market_type"] for b in item["books"] if books[b]["market_type"]})
            rows.append({
                "bundle_id": bundle_id, "lens": lens, "episode_id": item["id"], "kind": kind,
                "start_ns": start, "end_ns": end, "duration_ms": (end - start) / 1e6,
                "books": item["books"], "markets": sorted({leg["market_id"] for leg in legs if leg["market_id"]}),
                "venues": venues, "venue_pair": "+".join(venues), "censored": item["censored"],
                "end_reason": item["end_reason"],
                "net": None if net is None else float(Fraction(net["value"])),
                "net_exact": None if net is None else net["value"], "net_unit": None if net is None else net["unit"],
                "quantity": None if quantity is None else float(Fraction(quantity["value"])),
                "quantity_exact": None if quantity is None else quantity["value"],
                "pairing_class": item["detail"].get("flags", {}).get("pairing_class"),
                "settlement_review": item["detail"].get("flags", {}).get("settlement_review"),
                "stale_legs": item["detail"].get("flags", {}).get("stale_legs"),
                "flags_state": item["detail"].get("flags_state", "unavailable"),
                "edge_per_set": item["detail"].get("edge_per_set"),
                "t10_value": item["detail"].get("t10_value"),
                "seconds_to_capture_end": (capture_end_ns - start) / 1e9,
                "route_id": item["detail"].get("route_id"), "shares_leg_with": share, "dedup_group": group,
                "game": game, "market_types": types})
    return rows


def events_index(config, event_rows):
    """``events.json``: the events table for the site, with nanosecond times as decimal strings."""
    rows = [{**row, "capture_start_ns": None if row["capture_start_ns"] is None else str(row["capture_start_ns"])}
            for row in event_rows]
    return {"events_version": 1,
            "lenses": [{"lens": name, "label": lens["label"], "adapter": lens["adapter"]}
                       for name, lens in config["lenses"].items()],
            "events": rows}
