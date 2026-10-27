#!/usr/bin/env python3
"""Independent checker for a research aggregate version (docs/specs/RESEARCH_AGGREGATES_V1.md §9.3).

Usage: research_aggregate_check.py VERSION_DIR

It shares no logic with the views stage: it reads ``facts/*.parquet`` with plain pyarrow,
recomputes every view with straightforward loops, its own exact-number formatter, median,
nearest-rank percentile and interval arithmetic, compares against ``views/*.json`` and
writes ``VERSION_DIR/check.json``. The only shared piece is the Parquet schema module.

AMBIGUITIES (best reading implemented; mismatches caused by these need a human):

1. ``population`` key names are not specified. Only content is checked: the version name,
   the by-state event counts mapping, the key_prefix -> bundle count mapping, the minimum
   and maximum ``event_date`` of ok events and the fixed statement must each appear
   somewhere inside ``population``. ``notes`` is not compared.
2. The shape of the ``coverage`` object is not specified. Implemented: single-key groups
   are ``{value: count}`` mappings (a null value is the string "null"); two-key groups are
   lists of ``{k1, k2, count}`` sorted with null last. Names: events_by_state,
   events_by_context_state, events_by_period_basis, lenses_by_state (lens,state),
   books_by_profile_state, markets_by_availability_state, market_sets_by_joint_state,
   episodes_by_kind_ref_status (kind,ref_status), episodes_selection ([{kind, selected,
   unselected}]), relations_by_state, superseded_by_state. Events are counted over all
   events; every other table only over events with state ``ok``.
3. Superseded manifest entries: a list of objects with a ``state`` field, or a mapping of
   key -> object-with-state or key -> state string.
4. Statistic naming: an exact statistic ``x`` is written as ``x_exact`` and ``x`` (float);
   counts are plain integers. Percentile fields are named from the configured percentile
   ``p`` as ``duration_p<100p>_s`` (0.75 -> ``duration_p75_s``).
5. Sums of ``net_exact`` and executed values ignore units (``net_unit``/``value_unit``);
   empty sums are the exact ``"0"``; an empty median or percentile is null.
6. ``disagreement_h`` and ``edge_h`` in ``sibling_disagreement`` sum over all pairs of the
   class; ``joint_usable_h`` sums only known joint times; the pooled ``disagreement_share``
   is (sum disagreement over pairs with a known joint time) / (sum joint), null if the
   joint sum is 0. ``events`` counts distinct bundles of the class pairs.
7. ``gap_gross_median`` / ``gap_gross_max`` use all gross episodes with a non-null
   ``gap_gross_max_exact`` (selected or not).
8. ``top_pairs`` is the first N (config ``top_pairs_per_class``) pair rows of the class in
   pair-row order, including null shares if the class has too few non-null ones.
9. ``edge_by_period``: an event qualifies for market types T when its markets' non-null
   types include every type in T (split on ``+``). Row keys T come from the
   ``market_types`` of every episode of ok events (a T containing ``unknown`` never
   qualifies, so produces no row). Episodes and market sets are bucketed by the event's
   ``event_date`` / ``event_week`` (events with a null period are not bucketed).
   ``events``-less periods get no row. ``net_per_market_hour`` / ``executed_per_market_hour``
   are null when market_hours is 0. ``p90`` is nearest rank with p = 0.9.
10. ``disagreement_duration_by_venue_pair``: rows exist only for combinations with at least
    one selected episode. ``censored_share`` is censored selected episodes / selected
    episodes. Float fields of ``share_ge`` entries are ``share_exact`` and ``share``.
    Null ``venue_pair`` sorts last.
11. Selection recomputation: priority and greedy rule as §4; the lens order is the config
    ``lenses`` order (unknown lens last). ``displaced_by`` is accepted when it equals the
    ``episode_id`` of the earliest-visited conflicting selected episode, or ``<lens>:<id>``,
    ``<lens>/<id>`` or ``<lens>|<id>`` of it. For the separate displaced_by invariant any
    selected conflicting episode of the same event and kind is accepted.
12. Episodes whose (bundle, market_set) has no ``market_sets`` row are an invariant
    violation (spec says one row per set with at least one episode).
13. Sort order of None in ascending sorts is last; strings sort by code point.
14. ``config_sha256`` is compared with the manifest's value, not recomputed (the hashing
    convention is not stated).
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import math
import os
import sys
from collections import defaultdict
from fractions import Fraction
from pathlib import Path

import pyarrow.parquet as pq

STATEMENT = ("Events selected by Targeter v2: at least two venues and at least USD 25,000 known "
             "combined moneyline volume. Statistics describe this population, not all markets.")
HOUR_NS = Fraction(36 * 10**11)
SEC_NS = Fraction(10**9)
SCHEMA_PATH = Path(__file__).resolve().parent.parent / "replay" / "research" / "aggregate" / "facts.py"


def load_schemas():
    spec = importlib.util.spec_from_file_location("_checker_facts_schemas", SCHEMA_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.SCHEMAS


# ---------------------------------------------------------------- exact arithmetic helpers

def fmt(x):
    """Canonical exact string: decimal when the reduced denominator is 2^a5^b, else n/d."""
    x = Fraction(x)
    n, d = x.numerator, x.denominator
    if d == 1:
        return str(n)
    rest, twos, fives = d, 0, 0
    while rest % 2 == 0:
        rest //= 2
        twos += 1
    while rest % 5 == 0:
        rest //= 5
        fives += 1
    if rest != 1:
        return f"{n}/{d}"
    k = max(twos, fives)
    scaled = abs(n) * 10**k // d
    digits = str(scaled).rjust(k + 1, "0")
    whole, frac = digits[:-k], digits[-k:].rstrip("0")
    text = whole + ("." + frac if frac else "")
    return "-" + text if n < 0 else text


def parse(s):
    return None if s is None else Fraction(s)


def median(values):
    s = sorted(values)
    n = len(s)
    if n == 0:
        return None
    if n % 2:
        return s[n // 2]
    return (s[n // 2 - 1] + s[n // 2]) / 2


def percentile(values, p):
    s = sorted(values)
    n = len(s)
    if n == 0:
        return None
    k = max(1, math.ceil(Fraction(p) * n))
    return s[k - 1]


def union_intervals(intervals):
    """Sorted disjoint half-open intervals covering the input."""
    items = sorted((a, b) for a, b in intervals if b > a)
    out = []
    for a, b in items:
        if out and a <= out[-1][1]:
            if b > out[-1][1]:
                out[-1][1] = b
        else:
            out.append([a, b])
    return out


def measure(intervals):
    return sum(b - a for a, b in intervals)


def stat(name, value):
    return {name + "_exact": None if value is None else fmt(value),
            name: None if value is None else float(value)}


def ratio(num, den):
    if num is None or den is None or den == 0:
        return None
    return Fraction(num) / Fraction(den)


def total(values):
    out = Fraction(0)
    for v in values:
        out += v
    return out


def nullable_last(value):
    return (value is None, "" if value is None else value)


def desc_share_key(share):
    return (share is None, Fraction(0) if share is None else -share)


# ---------------------------------------------------------------- reading facts

class Ep:
    __slots__ = ("bundle", "lens", "id", "kind", "start", "end", "dur", "censored", "legs_key",
                 "market_set", "venue_pair", "market_types", "review", "gap", "net", "qty", "edge",
                 "ref_exec", "selected", "rank", "displaced", "ref_status", "pairing", "phase", "leg_decided",
                 "seconds_to_series")


EPISODE_COLUMNS = ["bundle_id", "lens", "episode_id", "kind", "start_ns", "end_ns", "duration_ns", "censored",
                   "legs_key", "market_set", "venue_pair", "market_types", "settlement_review",
                   "gap_gross_max_exact", "net_exact", "quantity_exact", "edge_per_set_exact",
                   "ref_executed_exact", "selected", "selection_rank", "displaced_by", "ref_status",
                   "pairing_class", "phase", "leg_decided_ns", "seconds_to_series_decided_exact"]


def load_episodes(path, ok_bundles):
    eps = []
    intern = sys.intern
    pf = pq.ParquetFile(path)
    for batch in pf.iter_batches(columns=EPISODE_COLUMNS, batch_size=50_000):
        d = batch.to_pydict()
        for i in range(batch.num_rows):
            bundle = d["bundle_id"][i]
            if bundle not in ok_bundles:
                continue
            e = Ep()
            e.bundle = intern(bundle)
            e.lens = intern(d["lens"][i])
            e.id = d["episode_id"][i]
            e.kind = intern(d["kind"][i])
            e.start = d["start_ns"][i]
            e.end = d["end_ns"][i]
            e.dur = d["duration_ns"][i]
            e.censored = bool(d["censored"][i])
            e.legs_key = d["legs_key"][i]
            e.market_set = intern(d["market_set"][i]) if d["market_set"][i] is not None else None
            vp = d["venue_pair"][i]
            e.venue_pair = intern(vp) if vp is not None else None
            mt = d["market_types"][i]
            e.market_types = intern(mt) if mt is not None else None
            e.review = bool(d["settlement_review"][i])
            e.gap = parse(d["gap_gross_max_exact"][i])
            e.net = parse(d["net_exact"][i])
            e.qty = parse(d["quantity_exact"][i])
            e.edge = parse(d["edge_per_set_exact"][i])
            e.ref_exec = parse(d["ref_executed_exact"][i])
            e.selected = bool(d["selected"][i])
            e.rank = d["selection_rank"][i]
            e.displaced = d["displaced_by"][i]
            rs = d["ref_status"][i]
            e.ref_status = intern(rs) if rs is not None else None
            e.pairing = d["pairing_class"][i]
            e.phase = d["phase"][i]
            e.leg_decided = d["leg_decided_ns"][i]
            e.seconds_to_series = d["seconds_to_series_decided_exact"][i]
            eps.append(e)
    return eps


def read_table(path, columns):
    return pq.read_table(path, columns=columns).to_pylist()


# ---------------------------------------------------------------- identity

def sha256_file(path):
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


def verify_files(root, manifest, schemas):
    result = {"facts": {}, "views": {}}
    ok = True
    facts = manifest.get("facts") or {}
    for name in schemas:
        entry = facts.get(name)
        info = {"pass": True, "errors": []}
        if entry is None:
            info["errors"].append("table missing from manifest")
        else:
            path = root / entry["path"]
            if not path.is_file():
                info["errors"].append("file missing")
            else:
                digest, size = sha256_file(path)
                if digest != entry.get("sha256"):
                    info["errors"].append(f"sha256 {digest} != manifest {entry.get('sha256')}")
                if size != entry.get("byte_length"):
                    info["errors"].append(f"byte_length {size} != manifest {entry.get('byte_length')}")
                try:
                    meta = pq.ParquetFile(path)
                    if meta.metadata.num_rows != entry.get("rows"):
                        info["errors"].append(f"rows {meta.metadata.num_rows} != manifest {entry.get('rows')}")
                    if not meta.schema_arrow.equals(schemas[name], check_metadata=False):
                        info["errors"].append("parquet schema differs from facts.SCHEMAS")
                except Exception as exc:  # noqa: BLE001 - reported, not raised
                    info["errors"].append(f"unreadable parquet: {exc}")
        info["pass"] = not info["errors"]
        ok = ok and info["pass"]
        result["facts"][name] = info
    for name, entry in sorted((manifest.get("views") or {}).items()):
        info = {"pass": True, "errors": []}
        path = root / entry["path"]
        if not path.is_file():
            info["errors"].append("file missing")
        else:
            digest, size = sha256_file(path)
            if digest != entry.get("sha256"):
                info["errors"].append(f"sha256 {digest} != manifest {entry.get('sha256')}")
            if size != entry.get("byte_length"):
                info["errors"].append(f"byte_length {size} != manifest {entry.get('byte_length')}")
        info["pass"] = not info["errors"]
        ok = ok and info["pass"]
        result["views"][name] = info
    result["pass"] = ok
    return result


# ---------------------------------------------------------------- the computation

class Data:
    pass


def load_data(root, manifest):
    d = Data()
    fp = {name: root / e["path"] for name, e in manifest["facts"].items()}
    d.cfg = manifest["config"]
    d.events = {}
    event_rows = read_table(fp["events"], ["bundle_id", "key_prefix", "state", "context_state", "game", "title",
                                           "period_basis", "event_date", "event_week", "scheduled_start_ns",
                                           "series_decided_ns", "series_decided_state"])
    for r in event_rows:
        d.events[r["bundle_id"]] = r
    d.all_events = event_rows
    d.ok = {b for b, r in d.events.items() if r["state"] == "ok"}
    d.all_lenses = read_table(fp["event_lenses"], ["bundle_id", "lens", "state"])   # coverage counts every event
    d.lenses = [r for r in d.all_lenses if r["bundle_id"] in d.ok]
    d.books = [r for r in read_table(fp["books"], ["bundle_id", "profile_state"]) if r["bundle_id"] in d.ok]
    d.markets = [r for r in read_table(fp["markets"], ["bundle_id", "market_id", "market_type", "two_sided_ns",
                                                       "availability_state", "decided_ns"]) if r["bundle_id"] in d.ok]
    d.leg_markets = defaultdict(set)
    for batch in pq.ParquetFile(fp["episode_legs"]).iter_batches(
            columns=["bundle_id", "lens", "episode_id", "market_id"]):
        for r in batch.to_pylist():
            d.leg_markets[(r["bundle_id"], r["lens"], r["episode_id"])].add(r["market_id"])
    d.relations = [r for r in read_table(fp["relations"], ["bundle_id", "state"]) if r["bundle_id"] in d.ok]
    d.market_sets = [r for r in read_table(fp["market_sets"], ["bundle_id", "market_set", "market_types",
                                                               "venue_pair", "relations", "joint_usable_ns",
                                                               "joint_state", "market_count"])
                     if r["bundle_id"] in d.ok]
    d.eps = load_episodes(fp["episodes"], d.ok)
    return d


def population_expected(d, version, manifest):
    states = defaultdict(int)
    for r in d.all_events:
        states[r["state"]] += 1
    # The inputs are what discovery read per key directory, before the commit choice.
    prefixes = {i["key_prefix"]: i["bundles"] for i in manifest.get("inputs") or []}
    dates = sorted(r["event_date"] for r in d.events.values() if r["state"] == "ok" and r["event_date"])
    return {"version": version, "states": dict(states), "prefixes": dict(prefixes),
            "dates": (dates[0], dates[-1]) if dates else None}


def walk(value):
    yield value
    if isinstance(value, dict):
        for v in value.values():
            yield from walk(v)
    elif isinstance(value, list):
        for v in value:
            yield from walk(v)


def check_population(pop, exp):
    problems = []
    nodes = list(walk(pop))
    state_rows = [{"state": k, "count": n} for k, n in sorted(exp["states"].items(), key=lambda kv: nullable_last(kv[0]))]
    if exp["states"] not in nodes and state_rows not in nodes:
        problems.append({"path": "population", "expected": f"event counts by state {exp['states']}", "actual": None})
    pref = exp["prefixes"]
    found = pref in nodes
    if not found:
        pairs = [n for n in nodes if isinstance(n, list) and n and all(isinstance(x, dict) for x in n)]
        for lst in pairs:
            vals = [set(map(str, x.values())) for x in lst]
            if all(any(p in v and str(c) in v for v in vals) for p, c in pref.items()) and len(lst) == len(pref):
                found = True
    if not found:
        problems.append({"path": "population", "expected": f"bundle counts by key prefix {pref}", "actual": None})
    if exp["dates"]:
        for date in exp["dates"]:
            if date not in nodes:
                problems.append({"path": "population", "expected": f"event date {date}", "actual": None})
    if STATEMENT not in nodes:
        problems.append({"path": "population", "expected": "the fixed population statement", "actual": None})
    return problems


def build_views(d, manifest, version):
    cfg = d.cfg
    eps = d.eps
    events = d.events
    pctiles = [str(p) for p in cfg["percentiles"]]
    thresholds = list(cfg["duration_thresholds_ms"])
    top_n = cfg["top_pairs_per_class"]

    by_set = defaultdict(list)
    for e in eps:
        by_set[(e.bundle, e.market_set)].append(e)

    def union_ns(es, kind):
        return measure(union_intervals([(e.start, e.end) for e in es if e.kind == kind]))

    # ---- pair rows
    pair_rows, pair_info = [], []
    for ms in d.market_sets:
        key = (ms["bundle_id"], ms["market_set"])
        es = by_set.get(key, [])
        ev = events[ms["bundle_id"]]
        gross = [e for e in es if e.kind == "gross"]
        net = [e for e in es if e.kind == "net"]
        gross_sel = [e for e in gross if e.selected]
        flagged = [e for e in net if e.selected and e.review]  # reported beside the money (decision 7)
        net_sel = [e for e in net if e.selected and not e.review]
        joint = ms["joint_usable_ns"]
        dis_ns = union_ns(es, "gross")
        edge_ns = union_ns(es, "net")
        share = ratio(dis_ns, joint)
        gaps = [e.gap for e in gross if e.gap is not None]
        row = {"bundle_id": ms["bundle_id"], "title": ev["title"], "event_date": ev["event_date"],
               "game": ev["game"], "market_set": ms["market_set"], "market_types": ms["market_types"],
               "relations": list(ms["relations"] or []), "venue_pair": ms["venue_pair"],
               "market_count": ms["market_count"], "lenses": sorted({e.lens for e in es})}
        row.update(stat("joint_usable_s", None if joint is None else Fraction(joint) / SEC_NS))
        row.update(stat("disagreement_s", Fraction(dis_ns) / SEC_NS))
        row.update(stat("disagreement_share", share))
        row.update(stat("longest_gross_s", Fraction(max(e.dur for e in gross)) / SEC_NS if gross else None))
        row["gross_episodes"] = len(gross)
        row["gross_selected"] = len(gross_sel)
        row["gross_unselected"] = len(gross) - len(gross_sel)
        row.update(stat("gap_gross_max", max(gaps) if gaps else None))
        row.update(stat("gap_gross_median", median(gaps)))
        row.update(stat("edge_s", Fraction(edge_ns) / SEC_NS))
        row["net_episodes"] = len(net)
        row["net_selected"] = len(net_sel)
        row["net_unselected"] = sum(1 for e in net if not e.selected)
        row.update(stat("net_sum", total(e.net for e in net_sel if e.net is not None)))
        row.update(stat("edge_per_set_median", median([e.edge for e in net_sel if e.edge is not None])))
        row.update(stat("executed_sum", total(e.ref_exec for e in net_sel if e.ref_exec is not None)))
        row["executed_unknown"] = sum(1 for e in net_sel if e.ref_exec is None)
        row["settlement_review_net"] = len(flagged)
        row.update(stat("settlement_review_net_sum", total(e.net for e in flagged if e.net is not None)))
        pair_rows.append(row)
        pair_info.append({"share": share, "joint": joint, "dis_ns": dis_ns, "edge_ns": edge_ns, "eps": es,
                          "ms": ms, "game": ev["game"], "row": row})
    order = sorted(range(len(pair_rows)), key=lambda i: (desc_share_key(pair_info[i]["share"]),
                                                          pair_rows[i]["bundle_id"], pair_rows[i]["market_set"]))
    pair_rows = [pair_rows[i] for i in order]
    pair_info = [pair_info[i] for i in order]
    views = {"sibling_pairs": pair_rows}

    # ---- classes
    classes = defaultdict(list)
    for info in pair_info:
        classes[(info["game"], info["ms"]["market_types"], info["ms"]["venue_pair"])].append(info)
    class_rows = []
    for (game, mt, vp), infos in classes.items():
        es = [e for i in infos for e in i["eps"]]
        gross = [e for e in es if e.kind == "gross"]
        flagged = [e for e in es if e.kind == "net" and e.selected and e.review]
        net_sel = [e for e in es if e.kind == "net" and e.selected and not e.review]
        known = [i for i in infos if i["joint"] is not None]
        joint_sum = sum(i["joint"] for i in known)
        pooled = ratio(sum(i["dis_ns"] for i in known), joint_sum)
        shares = [i["share"] for i in infos if i["share"] is not None]
        row = {"game": game, "market_types": mt, "venue_pair": vp, "pairs": len(infos),
               "events": len({i["ms"]["bundle_id"] for i in infos})}
        row.update(stat("joint_usable_h", Fraction(joint_sum) / HOUR_NS))
        row.update(stat("disagreement_h", Fraction(sum(i["dis_ns"] for i in infos)) / HOUR_NS))
        row.update(stat("disagreement_share", pooled))
        row.update(stat("pair_share_median", median(shares)))
        row.update(stat("pair_share_p90", percentile(shares, "0.9")))
        row.update(stat("gross_duration_median_s",
                        median([Fraction(e.dur) / SEC_NS for e in gross if e.selected])))
        row.update(stat("gap_gross_median", median([e.gap for e in gross if e.gap is not None])))
        row.update(stat("edge_h", Fraction(sum(i["edge_ns"] for i in infos)) / HOUR_NS))
        row["net_selected"] = len(net_sel)
        row["net_unselected"] = sum(1 for e in es if e.kind == "net" and not e.selected)
        row["gross_selected"] = sum(1 for e in gross if e.selected)
        row["gross_unselected"] = sum(1 for e in gross if not e.selected)
        row.update(stat("net_sum", total(e.net for e in net_sel if e.net is not None)))
        row.update(stat("edge_per_set_median", median([e.edge for e in net_sel if e.edge is not None])))
        row.update(stat("executed_sum", total(e.ref_exec for e in net_sel if e.ref_exec is not None)))
        row["executed_unknown"] = sum(1 for e in net_sel if e.ref_exec is None)
        row["settlement_review_net"] = len(flagged)
        row.update(stat("settlement_review_net_sum", total(e.net for e in flagged if e.net is not None)))
        row["relations"] = sorted({r for i in infos for r in (i["ms"]["relations"] or [])})
        tops = []
        # infos are in pair-row order; only pairs with a known share rank
        for i in [i for i in infos if i["share"] is not None][:top_n]:
            r = i["row"]
            t = {"bundle_id": r["bundle_id"], "title": r["title"], "event_date": r["event_date"],
                 "market_set": r["market_set"]}
            for name in ("disagreement_share", "disagreement_s", "net_sum"):
                t[name + "_exact"] = r[name + "_exact"]
                t[name] = r[name]
            tops.append(t)
        row["top_pairs"] = tops
        class_rows.append((row, pooled))
    class_rows.sort(key=lambda rp: (nullable_last(rp[0]["game"]), desc_share_key(rp[1]),
                                    nullable_last(rp[0]["market_types"]), nullable_last(rp[0]["venue_pair"])))
    views["sibling_disagreement"] = [r for r, _ in class_rows]

    # ---- edge_by_period
    types_of = defaultdict(set)
    market_list = defaultdict(list)
    for m in d.markets:
        if m["market_type"] is not None:
            types_of[m["bundle_id"]].add(m["market_type"])
        market_list[m["bundle_id"]].append(m)
    all_types = sorted({e.market_types for e in eps if e.market_types is not None})
    period_rows = []
    gross_union_by_set = {}
    for ms in d.market_sets:
        key = (ms["bundle_id"], ms["market_set"])
        gross_union_by_set[key] = union_ns(by_set.get(key, []), "gross")
    for kind, field in (("day", "event_date"), ("week", "event_week")):
        periods = defaultdict(list)
        for b in sorted(d.ok):
            p = events[b][field]
            if p is not None:
                periods[p].append(b)
        ep_idx = defaultdict(list)
        for e in eps:
            p = events[e.bundle][field]
            if p is not None:
                ep_idx[(p, e.market_types)].append(e)
        dis_idx = defaultdict(int)
        for ms in d.market_sets:
            p = events[ms["bundle_id"]][field]
            if p is not None:
                dis_idx[(p, ms["market_types"])] += gross_union_by_set[(ms["bundle_id"], ms["market_set"])]
        for t in all_types:
            needed = set(t.split("+"))
            for period, bundles in periods.items():
                qual = [b for b in bundles if needed <= types_of[b]]
                if not qual:
                    continue
                mh_ns = sum(m["two_sided_ns"] or 0 for b in qual for m in market_list[b]
                            if m["market_type"] in needed)
                mh = Fraction(mh_ns) / HOUR_NS
                es = ep_idx.get((period, t), [])
                flagged = [e for e in es if e.kind == "net" and e.selected and e.review]
                net_sel = [e for e in es if e.kind == "net" and e.selected and not e.review]
                edges = [e.edge for e in net_sel if e.edge is not None]
                nsum = total(e.net for e in net_sel if e.net is not None)
                xsum = total(e.ref_exec for e in net_sel if e.ref_exec is not None)
                row = {"period_kind": kind, "period": period, "market_types": t, "events": len(qual)}
                row.update(stat("market_hours", mh))
                row["net_selected"] = len(net_sel)
                row.update(stat("edge_per_set_median", median(edges)))
                row.update(stat("edge_per_set_p90", percentile(edges, "0.9")))
                row.update(stat("net_sum", nsum))
                row.update(stat("net_per_market_hour", ratio(nsum, mh)))
                row.update(stat("executed_sum", xsum))
                row.update(stat("executed_per_market_hour", ratio(xsum, mh)))
                row["executed_unknown"] = sum(1 for e in net_sel if e.ref_exec is None)
                row["settlement_review_net"] = len(flagged)
                row.update(stat("settlement_review_net_sum", total(e.net for e in flagged if e.net is not None)))
                row["gross_selected"] = sum(1 for e in es if e.kind == "gross" and e.selected)
                row["net_unselected"] = sum(1 for e in es if e.kind == "net" and not e.selected)
                row["gross_unselected"] = sum(1 for e in es if e.kind == "gross" and not e.selected)
                row.update(stat("disagreement_h", Fraction(dis_idx.get((period, t), 0)) / HOUR_NS))
                period_rows.append(row)
    period_rows.sort(key=lambda r: (r["period_kind"] != "day", r["period"], r["market_types"]))
    views["edge_by_period"] = period_rows

    # ---- duration by venue pair
    joint_of = {(m["bundle_id"], m["market_set"]): m["joint_usable_ns"] for m in d.market_sets}
    groups = defaultdict(list)
    for e in eps:
        if not e.selected:
            continue
        groups[(e.venue_pair, e.lens, e.kind)].append(e)
        groups[(e.venue_pair, "all", e.kind)].append(e)
    dur_rows = []
    for (vp, lens, kind), es in groups.items():
        durs = [Fraction(e.dur) / SEC_NS for e in es]
        row = {"venue_pair": vp, "lens": lens, "kind": kind, "episodes": len(es)}
        row.update(stat("duration_median_s", median(durs)))
        for p in pctiles:
            row.update(stat(f"duration_p{fmt(Fraction(p) * 100)}_s", percentile(durs, p)))
        row.update(stat("duration_max_s", max(durs)))
        shares = []
        for th in thresholds:
            share = Fraction(sum(1 for e in es if e.dur >= th * 10**6), len(es))
            entry = {"threshold_ms": th}
            entry.update(stat("share", share))
            shares.append(entry)
        row["share_ge"] = shares
        row.update(stat("censored_share", Fraction(sum(1 for e in es if e.censored), len(es))))
        distinct = {(e.bundle, e.market_set) for e in es}
        known = [joint_of.get(k) for k in distinct if joint_of.get(k) is not None]
        row.update(stat("pair_hours", Fraction(sum(known)) / HOUR_NS))
        row["pair_hours_unknown"] = len(distinct) - len(known)
        dur_rows.append(row)
    dur_rows.sort(key=lambda r: (nullable_last(r["venue_pair"]), r["kind"], r["lens"] != "all", r["lens"]))
    views["disagreement_duration_by_venue_pair"] = dur_rows

    # ---- edge by phase: independent loops over selected net facts
    phase_groups = defaultdict(list)
    for e in eps:
        if e.kind == "net" and e.selected:
            phase_groups[(e.lens, e.pairing, e.phase)].append(e)
    phase_rows = []
    for key in sorted(phase_groups, key=lambda k: tuple(nullable_last(v) for v in k)):
        es = phase_groups[key]
        clean = [e for e in es if not e.review]
        flagged = [e for e in es if e.review]
        row = dict(zip(("lens", "pairing_class", "phase"), key), episodes=len(es),
                   settlement_review_episodes=len(flagged))
        row.update(stat("net_sum", total(e.net for e in clean if e.net is not None)))
        row.update(stat("settlement_review_net_sum", total(e.net for e in flagged if e.net is not None)))
        row.update(stat("ref_executed_sum", total(e.ref_exec for e in clean if e.ref_exec is not None)))
        row.update(stat("median_edge_per_set", median([e.edge for e in es if e.edge is not None])))
        row.update(stat("median_duration_ms", median([Fraction(e.dur, 10**6) for e in es])))
        phase_rows.append(row)
    views["edge_by_phase"] = phase_rows

    # ---- coverage
    def count_map(values, name):
        return count_pairs([(v,) for v in values], (name,))

    def count_pairs(pairs, names):
        out = defaultdict(int)
        for p in pairs:
            out[p] += 1
        rows = []
        for key in sorted(out, key=lambda k: tuple(nullable_last(x) for x in k)):
            row = dict(zip(names, key))
            row["count"] = out[key]
            rows.append(row)
        return rows

    sup = manifest.get("superseded") or []
    sup_states = []
    if isinstance(sup, dict):
        for v in sup.values():
            sup_states.append((v.get("state") or "superseded") if isinstance(v, dict) else v)
    else:
        for v in sup:
            sup_states.append((v.get("state") or "superseded") if isinstance(v, dict) else v)
    sel_counts = {"gross": [0, 0], "net": [0, 0]}
    for e in eps:
        sel_counts.setdefault(e.kind, [0, 0])[0 if e.selected else 1] += 1
    coverage = {
        "events_by_state": count_map([r["state"] for r in d.all_events], "state"),
        "events_by_series_decided_state": count_map([r["series_decided_state"] for r in d.all_events], "series_decided_state"),
        "events_by_context_state": count_map([r["context_state"] for r in d.all_events], "context_state"),
        "events_by_period_basis": count_map([r["period_basis"] for r in d.all_events], "period_basis"),
        "lenses_by_state": count_pairs([(r["lens"], r["state"]) for r in d.all_lenses], ("lens", "state")),
        "books_by_profile_state": count_map([r["profile_state"] for r in d.books], "profile_state"),
        "markets_by_availability_state": count_map([r["availability_state"] for r in d.markets], "availability_state"),
        "market_sets_by_joint_state": count_map([r["joint_state"] for r in d.market_sets], "joint_state"),
        "episodes_by_kind_ref_status": count_pairs([(e.kind, e.ref_status) for e in eps], ("kind", "ref_status")),
        "episodes_by_kind_selection": [{"kind": k, "selected": v[0], "unselected": v[1]}
                               for k, v in sorted(sel_counts.items())],
        "relations_by_state": count_map([r["state"] for r in d.relations], "state"),
        "superseded_by_state": count_map(sup_states, "state"),
    }
    return views, coverage


# ---------------------------------------------------------------- comparison

def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def values_equal(exp, act):
    if is_num(exp) and is_num(act):
        if isinstance(exp, int) and isinstance(act, int):
            return exp == act
        scale = max(abs(exp), abs(act))
        return exp == act or abs(exp - act) <= 1e-12 * scale
    return type(exp) is type(act) and exp == act


def compare(exp, act, path, out):
    if isinstance(exp, dict) and isinstance(act, dict):
        for k in sorted(set(exp) | set(act)):
            sub = f"{path}.{k}" if path else k
            if k not in act:
                out.append({"path": sub, "expected": exp[k], "actual": "<missing>"})
            elif k not in exp:
                out.append({"path": sub, "expected": "<absent>", "actual": act[k]})
            else:
                compare(exp[k], act[k], sub, out)
    elif isinstance(exp, list) and isinstance(act, list):
        if len(exp) != len(act):
            out.append({"path": path + ".length", "expected": len(exp), "actual": len(act)})
        for i in range(min(len(exp), len(act))):
            compare(exp[i], act[i], f"{path}[{i}]", out)
    elif not values_equal(exp, act):
        out.append({"path": path, "expected": exp, "actual": act})


def summarize(mismatches, extra=None):
    res = {"pass": not mismatches, "mismatches": mismatches[:50], "mismatch_count": len(mismatches)}
    if extra:
        res.update(extra)
    return res


# ---------------------------------------------------------------- selection invariants

def overlap(a, b):
    return a.start < b.end and b.start < a.end


def legs_of(e):
    return frozenset(x for x in (e.legs_key or "").split(",") if x)


def check_selection(d):
    lens_order = {lens: i for i, lens in enumerate(d.cfg["lenses"])}
    groups = defaultdict(list)
    for e in d.eps:
        groups[(e.bundle, e.kind)].append(e)
    conflicts, displaced, recomputed, orphans = [], [], [], []
    known_sets = {(m["bundle_id"], m["market_set"]) for m in d.market_sets}
    for e in d.eps:
        if (e.bundle, e.market_set) not in known_sets:
            orphans.append({"bundle_id": e.bundle, "lens": e.lens, "episode_id": e.id, "market_set": e.market_set})
    for key in sorted(groups):
        es = groups[key]
        legs = {id(e): legs_of(e) for e in es}
        # 1. selected episodes must not conflict (sweep over start order)
        selected = sorted((e for e in es if e.selected), key=lambda e: (e.start, e.end))
        active = []
        for e in selected:
            active = [a for a in active if a.end > e.start]
            for a in active:
                if overlap(a, e) and legs[id(a)] & legs[id(e)]:
                    conflicts.append({"bundle_id": key[0], "kind": key[1], "a": a.id, "b": e.id})
            active.append(e)
        # 2. displaced_by of unselected episodes
        by_id = defaultdict(list)
        for e in selected:
            for alias in (e.id, f"{e.lens}:{e.id}", f"{e.lens}/{e.id}", f"{e.lens}|{e.id}"):
                by_id[alias].append(e)
        for e in es:
            if e.selected:
                if e.displaced is not None:
                    displaced.append({"bundle_id": key[0], "episode_id": e.id, "problem": "selected but displaced_by set"})
                continue
            if e.displaced is None:
                displaced.append({"bundle_id": key[0], "episode_id": e.id, "problem": "unselected without displaced_by"})
                continue
            cands = by_id.get(e.displaced, [])
            if not cands:
                displaced.append({"bundle_id": key[0], "episode_id": e.id,
                                  "problem": f"displaced_by {e.displaced!r} is not a selected episode of the event and kind"})
            elif not any(overlap(c, e) and legs[id(c)] & legs[id(e)] for c in cands):
                displaced.append({"bundle_id": key[0], "episode_id": e.id,
                                  "problem": f"displaced_by {e.displaced!r} does not conflict"})

        # 3. recompute the greedy selection from §4
        def prio(e):
            def known_desc(v):
                return (0, -v) if v is not None else (1, Fraction(0))
            return (known_desc(e.ref_exec), known_desc(e.qty), known_desc(e.net), -e.dur,
                    lens_order.get(e.lens, len(lens_order)), e.id)
        visit = sorted(es, key=prio)
        leg_index = defaultdict(list)
        for rank, e in enumerate(visit, 1):
            hits = [(r, s) for leg in legs[id(e)] for r, s in leg_index[leg] if overlap(s, e)]
            exp_sel = not hits
            exp_by = None
            if hits:
                exp_by = min(hits, key=lambda h: h[0])[1]
            else:
                for leg in legs[id(e)]:
                    leg_index[leg].append((rank, e))
            problems = []
            if e.selected != exp_sel:
                problems.append(f"selected {e.selected} expected {exp_sel}")
            if e.rank != rank:
                problems.append(f"selection_rank {e.rank} expected {rank}")
            if exp_by is not None:
                ok_forms = {exp_by.id, f"{exp_by.lens}:{exp_by.id}", f"{exp_by.lens}/{exp_by.id}",
                            f"{exp_by.lens}|{exp_by.id}"}
                if e.displaced not in ok_forms:
                    problems.append(f"displaced_by {e.displaced!r} expected {exp_by.id!r}")
            elif e.displaced is not None:
                problems.append(f"displaced_by {e.displaced!r} expected null")
            if problems:
                recomputed.append({"bundle_id": key[0], "kind": key[1], "lens": e.lens, "episode_id": e.id,
                                   "problems": problems})
    result = {}
    for name, items in (("selected_conflicts", conflicts), ("displaced_by", displaced),
                        ("selection_recomputed", recomputed), ("episodes_without_market_set_row", orphans)):
        result[name] = {"pass": not items, "violations": items[:50], "violation_count": len(items)}
    result["pass"] = all(v["pass"] for v in result.values())
    return result


# ---------------------------------------------------------------- main

def check_phases(d):
    markets = {(m["bundle_id"], m["market_id"]): m["decided_ns"] for m in d.markets}
    mismatches = []
    for e in d.eps:
        event = d.events[e.bundle]
        series = event["series_decided_ns"]
        leg_times = [markets[(e.bundle, m)] for m in d.leg_markets[(e.bundle, e.lens, e.id)]
                     if markets.get((e.bundle, m)) is not None]
        leg = min(leg_times) if leg_times else None
        if event["series_decided_state"] == "profile_unavailable":
            phase = "undetermined"
        elif series is not None and e.start >= series:
            phase = "post_match"
        elif leg is not None and e.start >= leg:
            phase = "after_leg_decided"
        elif leg is not None and leg - e.start <= d.cfg["decided"]["deciding_window_ms"] * 1_000_000:
            phase = "leg_deciding"
        elif event["scheduled_start_ns"] is not None and e.start < event["scheduled_start_ns"]:
            phase = "pre_match"
        else:
            phase = "in_play"
        seconds = None if series is None else fmt(Fraction(series - e.start, 10**9))
        compare({"phase": phase, "leg_decided_ns": leg, "seconds_to_series_decided_exact": seconds},
                {"phase": e.phase, "leg_decided_ns": e.leg_decided,
                 "seconds_to_series_decided_exact": e.seconds_to_series}, f"{e.bundle}/{e.lens}/{e.id}", mismatches)
    return summarize(mismatches)


def write_json_atomic(path, doc):
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=2, sort_keys=True)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


VIEW_NAMES = ("sibling_pairs", "sibling_disagreement", "edge_by_period",
              "disagreement_duration_by_venue_pair", "edge_by_phase", "coverage")


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print("usage: research_aggregate_check.py VERSION_DIR", file=sys.stderr)
        return 2
    root = Path(argv[0])
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    schemas = load_schemas()
    report = {"check_version": 1, "views": {}, "files": verify_files(root, manifest, schemas)}
    facts_ok = all(v["pass"] for v in report["files"]["facts"].values())
    ok = report["files"]["pass"]
    if not facts_ok:
        report["facts_invariants"] = {"pass": False, "error": "facts identity failed; not read"}
        ok = False
    else:
        try:
            d = load_data(root, manifest)
            version = root.name
            views, coverage = build_views(d, manifest, version)
            exp_pop = population_expected(d, version, manifest)
            for name in VIEW_NAMES:
                entry = (manifest.get("views") or {}).get(name)
                if entry is None or not (root / entry["path"]).is_file():
                    report["views"][name] = summarize([{"path": name, "expected": "view present",
                                                        "actual": "<missing>"}])
                    continue
                try:
                    actual = json.loads((root / entry["path"]).read_text(encoding="utf-8"))
                except ValueError as exc:
                    report["views"][name] = summarize([{"path": name, "expected": "valid JSON", "actual": str(exc)}])
                    continue
                expected = {"view": name, "view_version": 2, "config_sha256": manifest.get("config_sha256"),
                            "rows": [] if name == "coverage" else views[name]}
                if name == "coverage":
                    expected["coverage"] = coverage
                actual_cmp = {k: v for k, v in actual.items() if k not in ("population", "notes")}
                mismatches = []
                compare(expected, actual_cmp, "", mismatches)
                mismatches.extend(check_population(actual.get("population"), exp_pop))
                report["views"][name] = summarize(mismatches)
            report["views_unchecked"] = sorted(set(manifest.get("views") or {}) - set(VIEW_NAMES))
            report["facts_invariants"] = check_selection(d)
            report["phases"] = check_phases(d)
            ok = ok and report["phases"]["pass"]
        except Exception as exc:  # noqa: BLE001 - a crash is a failed check, visibly
            report["error"] = f"{type(exc).__name__}: {exc}"
            ok = False
        ok = ok and all(v["pass"] for v in report["views"].values()) and len(report["views"]) == len(VIEW_NAMES)
        ok = ok and report.get("facts_invariants", {}).get("pass", False) and "error" not in report
    report["pass"] = bool(ok)
    write_json_atomic(root / "check.json", report)
    print(f"aggregate-check {'PASS' if ok else 'FAIL'}: {root}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
