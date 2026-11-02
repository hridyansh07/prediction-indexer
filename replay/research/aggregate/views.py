"""Cross-event views computed from the fact tables (docs/specs/RESEARCH_AGGREGATES_V1.md §4-§6).

Exact arithmetic (``Fraction``) throughout; floats are display copies beside every ``_exact`` string. Counts and
money use ``selected`` episodes; time uses the interval union of all episodes of a kind on a market set.
"""

from __future__ import annotations

from bisect import bisect_left
from fractions import Fraction
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from replay.research.realism import exact_ratio

VIEW_VERSION = 3
NS_S = 10 ** 9
NS_H = 36 * 10 ** 11
SEP = "\x1f"
MAX_EPISODES = 10_000_000
STATEMENT = ("Events selected by Targeter v2: at least two venues and at least USD 25,000 known combined "
             "moneyline volume. Statistics describe this population, not all markets.")

EPISODE_COLUMNS = (
    "bundle_id", "lens", "kind", "market_set", "market_types", "venue_pair", "start_ns", "end_ns", "duration_ns",
    "censored", "settlement_review", "gap_gross_max_exact", "net_exact", "edge_per_set_exact",
    "ref_executed_exact", "selected", "event_date", "event_week", "pairing_class", "phase")


def _read(version_dir, name, columns):
    return pq.read_table(Path(version_dir) / "facts" / f"{name}.parquet", columns=list(columns))


def _enc(column):
    """(int64 Arrow codes, dictionary list) of a column; null is a dictionary value of its own (``None``)."""
    unique = pc.unique(column)
    return pc.index_in(column, value_set=unique).cast(pa.int64()), unique.to_pylist()


def _frac(value, cache):
    if value is None:
        return None
    found = cache.get(value)
    if found is None:
        found = cache[value] = Fraction(value)
    return found


def _put(row, name, value):
    """Write the exact string and the display float of a statistic (a Fraction or None)."""
    row[name + "_exact"] = None if value is None else exact_ratio(value)
    row[name] = None if value is None else float(value)


def _ratio(numerator, denominator):
    return None if denominator in (0, None) or numerator is None else Fraction(numerator) / denominator


def _scaled(value, divisor):
    return None if value is None else Fraction(value, divisor)


def median(ordered):
    """Exact median of an ascending list: the middle value, or the mean of the two middle values."""
    n = len(ordered)
    if not n:
        return None
    return Fraction(ordered[n // 2]) if n % 2 else (Fraction(ordered[n // 2 - 1]) + Fraction(ordered[n // 2])) / 2


def nearest_rank(ordered, p):
    """Nearest-rank percentile: the value at 1-based position ceil(p*n) of an ascending list."""
    n = len(ordered)
    if not n:
        return None
    p = Fraction(p)
    rank = min(n, max(1, -((-p.numerator * n) // p.denominator)))
    return Fraction(ordered[rank - 1])


def _desc_null_last(value):
    return (value is None, -value if value is not None else 0)


def _none_last(value):
    return (value is None, "" if value is None else value)


def _counts(values, key_names):
    """Sorted rows ``{<keys>, count}`` of the distinct key tuples (nulls last)."""
    tally = {}
    for key in values:
        tally[key] = tally.get(key, 0) + 1
    return [dict(zip(key_names, key), count=n) for key, n in sorted(tally.items(), key=lambda item: tuple(_none_last(k) for k in item[0]))]


def _counts_col(table, columns):
    grouped = table.group_by(list(columns)).aggregate([([], "count_all")])
    rows = zip(*(grouped[c].to_pylist() for c in columns), grouped["count_all"].to_pylist())
    return sorted((dict(zip(columns, key), count=n) for *key, n in rows),
                  key=lambda row: tuple(_none_last(row[c]) for c in columns))


class _Set:
    """Accumulator of one (event, market set)."""
    __slots__ = ("lenses", "gross_n", "gross_sel", "gaps", "gross_dur", "longest", "net_n", "net_sel", "net_sum",
                 "edges", "exec_sum", "exec_unknown", "sr", "sr_sum", "net_unsel", "union", "lens_names")

    def __init__(self):
        self.lenses, self.gross_n, self.gross_sel, self.gaps, self.gross_dur, self.longest = set(), 0, 0, [], [], None
        self.net_n, self.net_sel, self.net_sum, self.edges = 0, 0, Fraction(0), []
        self.exec_sum, self.exec_unknown, self.sr, self.union, self.lens_names = Fraction(0), 0, 0, {}, []
        self.sr_sum, self.net_unsel = Fraction(0), 0


class _Cell:
    """Accumulator of one (period kind, period, market types) cell."""
    __slots__ = ("net_sel", "net_unsel", "gross_sel", "gross_unsel", "edges", "net_sum", "exec_sum", "exec_unknown",
                 "sr", "sr_sum", "dis_ns", "events", "market_ns")

    def __init__(self):
        self.net_sel = self.net_unsel = self.gross_sel = self.gross_unsel = self.exec_unknown = self.sr = 0
        self.edges, self.net_sum, self.exec_sum, self.sr_sum = [], Fraction(0), Fraction(0), Fraction(0)
        self.dis_ns = self.events = self.market_ns = 0


def _scan(episodes, set_ids, kinds, lens, vp, cells_codes):
    """One pass over the episodes sorted by (set, kind, start): per-set, per-cell and duration-group accumulators
    plus the per-set interval unions."""
    n = episodes.num_rows
    cache = {}
    kind_list, set_list, lens_list, vp_list = (a.to_pylist() for a in (kinds["codes"], set_ids, lens["codes"], vp["codes"]))
    start, end, dur = (episodes[c].fill_null(0).to_pylist() for c in ("start_ns", "end_ns", "duration_ns"))
    sel, review, cens = (episodes[c].fill_null(False).to_pylist() for c in ("selected", "settlement_review", "censored"))
    gap, net, edge, executed = (episodes[c].to_pylist() for c in
                                ("gap_gross_max_exact", "net_exact", "edge_per_set_exact", "ref_executed_exact"))
    mtc, dc, wc = cells_codes
    gross, netk = kinds["gross"], kinds["net"]
    sets, cells, groups = {}, {}, {}
    current, current_kind, run_start, run_end, agg = None, None, 0, 0, None

    def close():
        if current_kind is not None:
            agg.union[current_kind] = agg.union.get(current_kind, 0) + run_end - run_start

    for i in range(n):
        s, k = set_list[i], kind_list[i]
        if s != current:
            close()
            current, current_kind = s, None
            agg = sets[s] = _Set()
        if k != current_kind:
            close()
            current_kind, run_start, run_end = k, start[i], end[i]
        elif start[i] <= run_end:
            if end[i] > run_end:
                run_end = end[i]
        else:
            agg.union[k] = agg.union.get(k, 0) + run_end - run_start
            run_start, run_end = start[i], end[i]
        agg.lenses.add(lens_list[i])
        picked = sel[i]
        if picked and (k == gross or k == netk):
            for key in ((vp_list[i], lens_list[i], k), (vp_list[i], -1, k)):
                group = groups.get(key) or groups.setdefault(key, [[], 0, set()])
                group[0].append(dur[i])
                group[1] += 1 if cens[i] else 0
                group[2].add(s)
        targets = [c for c in ((0, mtc[i], dc[i]), (1, mtc[i], wc[i])) if c[2] is not None]
        cell_rows = [cells.get(c) or cells.setdefault(c, _Cell()) for c in targets]
        if k == gross:
            agg.gross_n += 1
            g = _frac(gap[i], cache)
            if g is not None:
                agg.gaps.append(g)
            if agg.longest is None or dur[i] > agg.longest:
                agg.longest = dur[i]
            if picked:
                agg.gross_sel += 1
                agg.gross_dur.append(dur[i])
            for cell in cell_rows:
                if picked:
                    cell.gross_sel += 1
                else:
                    cell.gross_unsel += 1
        elif k == netk:
            agg.net_n += 1
            if not picked:
                agg.net_unsel += 1
                for cell in cell_rows:
                    cell.net_unsel += 1
                continue
            value, e, x = _frac(net[i], cache), _frac(edge[i], cache), _frac(executed[i], cache)
            if review[i]:
                # Decision 7: a settlement-review episode is reported beside the money, never inside it.
                agg.sr += 1
                agg.sr_sum += value or 0
                for cell in cell_rows:
                    cell.sr += 1
                    cell.sr_sum += value or 0
                continue
            agg.net_sel += 1
            if value is not None:
                agg.net_sum += value
            if e is not None:
                agg.edges.append(e)
            if x is None:
                agg.exec_unknown += 1
            else:
                agg.exec_sum += x
            for cell in cell_rows:
                cell.net_sel += 1
                if value is not None:
                    cell.net_sum += value
                if e is not None:
                    cell.edges.append(e)
                if x is None:
                    cell.exec_unknown += 1
                else:
                    cell.exec_sum += x
    close()
    return sets, cells, groups


def _union_ns(agg, kind_code):
    return agg.union.get(kind_code, 0) if agg is not None else 0


def _pair_rows(market_sets, events, set_of, sets, kinds):
    """One row per market_sets row (§6.1), plus the accumulator it came from, in the spec's order."""
    rows = []
    gross_code, net_code = kinds["gross"], kinds["net"]
    for m in market_sets:
        event = events[m["bundle_id"]]
        agg = sets.get(set_of.get(m["bundle_id"] + SEP + m["market_set"]))
        agg = agg or _Set()
        joint = m["joint_usable_ns"]
        dis_ns, edge_ns = _union_ns(agg, gross_code), _union_ns(agg, net_code)
        row = {"bundle_id": m["bundle_id"], "title": event["title"], "event_date": event["event_date"],
               "game": event["game"], "market_set": m["market_set"], "market_types": m["market_types"],
               "relations": list(m["relations"] or []), "venue_pair": m["venue_pair"],
               "market_count": m["market_count"], "lenses": agg.lens_names,
               "gross_episodes": agg.gross_n, "gross_selected": agg.gross_sel,
               "gross_unselected": agg.gross_n - agg.gross_sel, "net_episodes": agg.net_n,
               "net_selected": agg.net_sel, "net_unselected": agg.net_unsel,
               "executed_unknown": agg.exec_unknown, "settlement_review_net": agg.sr}
        _put(row, "joint_usable_s", _scaled(joint, NS_S))
        _put(row, "disagreement_s", Fraction(dis_ns, NS_S))
        share = _ratio(dis_ns, joint) if joint else None
        _put(row, "disagreement_share", share)
        _put(row, "longest_gross_s", _scaled(agg.longest, NS_S))
        _put(row, "gap_gross_max", max(agg.gaps) if agg.gaps else None)
        _put(row, "gap_gross_median", median(sorted(agg.gaps)))
        _put(row, "edge_s", Fraction(edge_ns, NS_S))
        _put(row, "net_sum", agg.net_sum)
        _put(row, "edge_per_set_median", median(sorted(agg.edges)))
        _put(row, "executed_sum", agg.exec_sum)
        _put(row, "settlement_review_net_sum", agg.sr_sum)
        rows.append((row, agg, share, dis_ns, edge_ns, joint))
    rows.sort(key=lambda r: (_desc_null_last(r[2]), r[0]["bundle_id"], r[0]["market_set"]))
    return rows


def _sibling_disagreement(pairs, top_n):
    classes = {}
    for entry in pairs:
        row = entry[0]
        classes.setdefault((row["game"], row["market_types"], row["venue_pair"]), []).append(entry)
    out = []
    for (game, types, venue_pair), group in classes.items():
        known = [e for e in group if e[5] is not None]
        joint_known = sum(e[5] for e in known)
        dis_known = sum(e[3] for e in known)
        shares = sorted(e[2] for e in group if e[2] is not None)
        gaps, edges, durations = [], [], []
        for e in group:
            gaps += e[1].gaps
            edges += e[1].edges
            durations += e[1].gross_dur
        row = {"game": game, "market_types": types, "venue_pair": venue_pair, "pairs": len(group),
               "events": len({e[0]["bundle_id"] for e in group}),
               "net_selected": sum(e[1].net_sel for e in group), "net_unselected": sum(e[0]["net_unselected"] for e in group),
               "gross_selected": sum(e[1].gross_sel for e in group),
               "gross_unselected": sum(e[0]["gross_unselected"] for e in group),
               "executed_unknown": sum(e[1].exec_unknown for e in group),
               "settlement_review_net": sum(e[1].sr for e in group),
               "relations": sorted({r for e in group for r in e[0]["relations"]})}
        _put(row, "joint_usable_h", Fraction(joint_known, NS_H))
        _put(row, "disagreement_h", Fraction(sum(e[3] for e in group), NS_H))
        _put(row, "disagreement_share", _ratio(dis_known, joint_known) if known else None)
        _put(row, "pair_share_median", median(shares))
        _put(row, "pair_share_p90", nearest_rank(shares, "0.9"))
        _put(row, "gross_duration_median_s", _scaled(median(sorted(durations)), NS_S))
        _put(row, "gap_gross_median", median(sorted(gaps)))
        _put(row, "edge_h", Fraction(sum(e[4] for e in group), NS_H))
        _put(row, "net_sum", sum((e[1].net_sum for e in group), Fraction(0)))
        _put(row, "edge_per_set_median", median(sorted(edges)))
        _put(row, "executed_sum", sum((e[1].exec_sum for e in group), Fraction(0)))
        _put(row, "settlement_review_net_sum", sum((e[1].sr_sum for e in group), Fraction(0)))
        top = []
        for e in [e for e in group if e[2] is not None][:top_n]:  # `group` keeps the pair-row order
            t = {k: e[0][k] for k in ("bundle_id", "title", "event_date", "market_set")}
            for name in ("disagreement_share", "disagreement_s", "net_sum"):
                t[name + "_exact"], t[name] = e[0][name + "_exact"], e[0][name]
            top.append(t)
        row["top_pairs"] = top
        out.append((row, _desc_null_last(_ratio(dis_known, joint_known) if known else None)))
    out.sort(key=lambda r: (_none_last(r[0]["game"]), r[1], r[0]["market_types"] or "", r[0]["venue_pair"] or ""))
    return [r[0] for r in out]


def _periods(events, markets, types):
    """Cells' event counts and exposure: every market-types value crossed with the periods of qualifying events."""
    exposure = {}
    for m in markets:
        by_type = exposure.setdefault(m["bundle_id"], {})
        t = m["market_type"] or "unknown"
        by_type[t] = by_type.get(t, 0) + (m["two_sided_ns"] or 0)
    out = {}
    for bundle, by_type in exposure.items():
        event = events.get(bundle)
        if event is None:
            continue
        for combo in types:
            parts = combo.split("+")
            if all(p in by_type for p in parts):
                for kind, period in ((0, event["event_date"]), (1, event["event_week"])):
                    if period is not None:
                        out[(kind, period, combo)] = out.get((kind, period, combo), (0, 0))
                        count, ns = out[(kind, period, combo)]
                        out[(kind, period, combo)] = (count + 1, ns + sum(by_type[p] for p in parts))
    return out


def _edge_by_period(cells, qualifying, set_unions):
    keyed = {}
    for key, cell in cells.items():
        keyed[key] = cell
    for key in qualifying:
        keyed.setdefault(key, _Cell())
    for key, ns in set_unions.items():
        keyed.setdefault(key, _Cell()).dis_ns += ns
    rows = []
    for (kind, period, types), cell in keyed.items():
        events, market_ns = qualifying.get((kind, period, types), (0, 0))
        hours = Fraction(market_ns, NS_H)
        edges = sorted(cell.edges)
        row = {"period_kind": "day" if kind == 0 else "week", "period": period, "market_types": types,
               "events": events, "net_selected": cell.net_sel, "net_unselected": cell.net_unsel,
               "gross_selected": cell.gross_sel, "gross_unselected": cell.gross_unsel,
               "executed_unknown": cell.exec_unknown, "settlement_review_net": cell.sr}
        _put(row, "market_hours", hours)
        _put(row, "edge_per_set_median", median(edges))
        _put(row, "edge_per_set_p90", nearest_rank(edges, "0.9"))
        _put(row, "net_sum", cell.net_sum)
        _put(row, "net_per_market_hour", _ratio(cell.net_sum, hours))
        _put(row, "executed_sum", cell.exec_sum)
        _put(row, "executed_per_market_hour", _ratio(cell.exec_sum, hours))
        _put(row, "settlement_review_net_sum", cell.sr_sum)
        _put(row, "disagreement_h", Fraction(cell.dis_ns, NS_H))
        rows.append(row)
    rows.sort(key=lambda r: (r["period_kind"] != "day", r["period"], r["market_types"]))
    return rows


def _pname(p):
    return "p" + exact_ratio(Fraction(p) * 100).replace(".", "_")


def _duration_rows(groups, joint_by_set, vp, lens, kinds, config):
    """§6.3 rows over selected episodes: per (venue pair, lens, kind), plus a pooled ``all`` lens."""
    kind_names = {kinds["gross"]: "gross", kinds["net"]: "net"}
    thresholds = [t * 10 ** 6 for t in config["duration_thresholds_ms"]]
    rows = []
    for (v, ln, kd), (durations, censored, ids) in groups.items():
        ordered = sorted(durations)
        n = len(ordered)
        joints = [joint_by_set.get(i) for i in ids]
        row = {"venue_pair": vp["values"][v], "lens": "all" if ln < 0 else lens["values"][ln], "kind": kind_names[kd],
               "episodes": n}
        _put(row, "duration_median_s", _scaled(median(ordered), NS_S))
        for p in config["percentiles"]:
            _put(row, f"duration_{_pname(p)}_s", _scaled(nearest_rank(ordered, p), NS_S))
        _put(row, "duration_max_s", Fraction(ordered[-1], NS_S))
        row["share_ge"] = []
        for ms, t in zip(config["duration_thresholds_ms"], thresholds):
            item = {"threshold_ms": ms}
            _put(item, "share", Fraction(n - bisect_left(ordered, t), n))
            row["share_ge"].append(item)
        _put(row, "censored_share", Fraction(censored, n))
        _put(row, "pair_hours", Fraction(sum(j for j in joints if j is not None), NS_H))
        row["pair_hours_unknown"] = sum(1 for j in joints if j is None)
        rows.append(row)
    rows.sort(key=lambda r: (_none_last(r["venue_pair"]), r["kind"], r["lens"] != "all", r["lens"]))
    return rows


def _encoded(column):
    codes, values = _enc(column)
    return {"codes": codes, "values": values}


def _population(inputs, events_all, ok_events):
    dates = sorted(e["event_date"] for e in ok_events if e["event_date"] is not None)
    return {
        # No aggregate version here: the version hashes the manifest, which contains these views' outputs' inputs, so
        # naming it would be circular. The corpus is identified by its inputs instead.
        "inputs": sorted(({"key_prefix": i.get("key_prefix"), "corpus_key": i.get("corpus_key"),
                           "bundles": len(i["bundles"]) if isinstance(i.get("bundles"), (list, tuple, dict))
                           else i.get("bundles")} for i in inputs),
                         key=lambda i: (_none_last(i["key_prefix"]), _none_last(i["corpus_key"]))),
        "events_by_state": _counts(((e["state"],) for e in events_all), ["state"]),
        "event_date_range": {"first": dates[0] if dates else None, "last": dates[-1] if dates else None},
        "statement": STATEMENT,
    }


def build_views(version_dir, manifest_core):
    """The five view documents of §6 as ``{name: document}`` from ``version_dir/facts``."""
    config = manifest_core["config"]
    top_n = config["top_pairs_per_class"]
    has_settlements = "event_settlements" in manifest_core.get("facts", {})
    excluded = {}
    if has_settlements:
        excluded = {r["bundle_id"]: r["exclusion_reason"] for r in _read(
            version_dir, "event_settlements", ("bundle_id", "excluded", "exclusion_reason")).to_pylist() if r["excluded"]}

    def read(name, columns):
        table = _read(version_dir, name, tuple(dict.fromkeys(("bundle_id", *columns))))
        if excluded:
            table = table.filter(pc.invert(pc.is_in(table["bundle_id"], value_set=pa.array(list(excluded)))))
        return table.select(list(columns))

    original_events = _read(version_dir, "events", ("bundle_id", "state", "context_state", "game", "title", "event_date",
                                                   "event_week", "period_basis", "series_decided_state")).to_pylist()
    events_all = [e for e in original_events if e["bundle_id"] not in excluded]
    ok_events = [e for e in events_all if e["state"] == "ok"]
    events = {e["bundle_id"]: e for e in ok_events}
    inputs = manifest_core["inputs"]
    population = _population(inputs["corpus"] if has_settlements else inputs, events_all, ok_events)

    columns = EPISODE_COLUMNS + ("ref_status",) + (("episode_id",) if has_settlements else ())
    episodes_all = read("episodes", columns)
    if has_settlements:
        settled = read("episode_settlements", ("bundle_id", "lens", "episode_id", "settlement_state",
                                               "actual_net_exact", "after_official_end"))
        keys = ("bundle_id", "lens", "episode_id")
        episodes_all = episodes_all.join(settled, keys=list(keys), join_type="left outer")
    require_bound(episodes_all.num_rows)
    coverage_episodes = {
        "by_kind_ref_status": _counts_col(episodes_all.select(["kind", "ref_status"]), ("kind", "ref_status")),
        "selection": [],
    }
    tally = {}
    for row in _counts_col(episodes_all.select(["kind", "selected"]), ("kind", "selected")):
        slot = tally.setdefault(row["kind"], {"kind": row["kind"], "selected": 0, "unselected": 0})
        slot["selected" if row["selected"] else "unselected"] += row["count"]
    coverage_episodes["selection"] = sorted(tally.values(), key=lambda r: _none_last(r["kind"]))

    episodes = episodes_all.filter(pc.is_in(episodes_all["bundle_id"], value_set=pa.array(list(events), pa.string())))
    del episodes_all
    market_sets = [m for m in read("market_sets", (
        "bundle_id", "market_set", "market_count", "market_types", "venue_pair", "relations", "joint_usable_ns",
        "joint_state")).to_pylist() if m["bundle_id"] in events]
    markets_table = read("markets", ("bundle_id", "market_type", "two_sided_ns", "availability_state"))
    markets = [m for m in markets_table.to_pylist() if m["bundle_id"] in events]

    joined = pc.binary_join_element_wise(episodes["bundle_id"], episodes["market_set"], SEP)
    set_codes, set_values = _enc(joined)
    kinds = _encoded(episodes["kind"])
    kinds["gross"] = kinds["values"].index("gross") if "gross" in kinds["values"] else -1
    kinds["net"] = kinds["values"].index("net") if "net" in kinds["values"] else -1
    order = pc.sort_indices(pa.table({"s": set_codes, "k": kinds["codes"], "t": episodes["start_ns"].fill_null(0)}),
                            sort_keys=[("s", "ascending"), ("k", "ascending"), ("t", "ascending")])
    episodes = episodes.take(order)
    set_codes, kinds["codes"] = pc.take(set_codes, order), pc.take(kinds["codes"], order)
    lens = _encoded(episodes["lens"])
    vp = _encoded(episodes["venue_pair"])
    mt = _encoded(episodes["market_types"])
    date, week = _encoded(episodes["event_date"]), _encoded(episodes["event_week"])
    mt_names = [v or "unknown" for v in mt["values"]]
    cells_codes = ([mt_names[c] for c in mt["codes"].to_pylist()],
                   [date["values"][c] for c in date["codes"].to_pylist()],
                   [week["values"][c] for c in week["codes"].to_pylist()])
    sets, cells, groups = _scan(episodes, set_codes, kinds, lens, vp, cells_codes)
    lens_values = lens["values"]
    for agg in sets.values():
        agg.lens_names = sorted(lens_values[c] for c in agg.lenses)
    set_of = {key: i for i, key in enumerate(set_values)}

    pairs = _pair_rows(market_sets, events, set_of, sets, kinds)
    # Gross union time per (period, market types) for the edge view, from the market sets' own types and event.
    set_unions = {}
    for m in market_sets:
        agg = sets.get(set_of.get(m["bundle_id"] + SEP + m["market_set"]))
        if agg is None:
            continue
        event = events[m["bundle_id"]]
        ns = agg.union.get(kinds["gross"], 0)
        for kind, period in ((0, event["event_date"]), (1, event["event_week"])):
            if period is not None and ns:
                key = (kind, period, m["market_types"])
                set_unions[key] = set_unions.get(key, 0) + ns
    edge_types = sorted(set(mt_names))
    qualifying = _periods(events, markets, edge_types)
    string_cells = {}
    for (kind, mt_name, period), cell in cells.items():
        string_cells[(kind, period, mt_name)] = cell
    del cells

    joint_by_set = {set_of[k]: m["joint_usable_ns"] for m in market_sets
                    if (k := m["bundle_id"] + SEP + m["market_set"]) in set_of}
    duration_rows = _duration_rows(groups, joint_by_set, vp, lens, kinds, config)

    coverage = {
        "events_by_state": _counts(((e["state"],) for e in events_all), ["state"]),
        "events_by_series_decided_state": _counts(((e["series_decided_state"],) for e in events_all), ["series_decided_state"]),
        "events_by_context_state": _counts(((e["context_state"],) for e in events_all), ["context_state"]),
        "events_by_period_basis": _counts(((e["period_basis"],) for e in events_all), ["period_basis"]),
        "lenses_by_state": _counts_col(read("event_lenses", ("lens", "state")), ("lens", "state")),
        "books_by_profile_state": _counts_col(read("books", ("profile_state",)), ("profile_state",)),
        "markets_by_availability_state": _counts_col(markets_table.select(["availability_state"]), ("availability_state",)),
        "market_sets_by_joint_state": _counts_col(read("market_sets", ("joint_state",)), ("joint_state",)),
        "episodes_by_kind_ref_status": coverage_episodes["by_kind_ref_status"],
        "episodes_by_kind_selection": coverage_episodes["selection"],
        "relations_by_state": _counts_col(read("relations", ("state",)), ("state",)),
        "superseded_by_state": _counts(((r.get("state") or "superseded",) for r in manifest_core.get("superseded", [])
                                       if r.get("bundle_id") not in excluded), ["state"]),
    }
    if has_settlements:
        coverage["excluded_events"] = {
            "counts_by_reason": _counts(((reason,) for reason in excluded.values()), ["reason"]),
            "events": [{"bundle_id": e["bundle_id"], "title": e["title"], "reason": excluded[e["bundle_id"]]}
                       for e in sorted(original_events, key=lambda e: e["bundle_id"]) if e["bundle_id"] in excluded]}
        coverage["settlement_states"] = _counts_col(read("settlements", ("venue", "state")), ("venue", "state"))

    def document(name, rows, notes, **extra):
        return {"view": name, "view_version": VIEW_VERSION if has_settlements else 2, "config_sha256": manifest_core["config_sha256"],
                "population": population, "notes": notes, "rows": rows, **extra}

    common = [
        "Only events with state ok contribute; coverage counts every event.",
        "Counts and money use selected episodes (one opportunity once); *_unselected counts the episodes the selection "
        "removed. Time is the union of all episodes of that kind on the market set, selected or not.",
        "Money is summed as recorded, without conversion between net units.",
        "Selected net episodes flagged settlement_review are excluded from net_selected, net_sum, edge medians and "
        "executed values; they are counted in settlement_review_net and summed in settlement_review_net_sum.",
        "Fractions and medians are exact; the float beside each *_exact is a display copy.",
    ]
    pair_rows = [p[0] for p in pairs]
    documents = {
        "edge_by_phase": document("edge_by_phase", _edge_by_phase(episodes), [
            "Selected net episodes, including settlement review, grouped by lens, pairing class and phase.",
            "Net and reference executed sums exclude settlement review; review count and net are reported separately.",
            "Both medians include review episodes; censored durations are lower bounds.",
            "Reference execution sums known values only; no-trade is zero and unknown is null, as in existing views.",
            "Phase is a retrospective quote-based timing tag, not an official settlement or game-state fact."]),
        "sibling_pairs": document("sibling_pairs", pair_rows, common + [
            "longest_gross_s is the longest gross episode of the set, selected or not; gap_gross_max and "
            "gap_gross_median cover all gross episodes of the set.",
            "disagreement_share is null when the joint usable time is null or 0.",
            "A market set with no episodes still has a row, with zero counts."]),
        "sibling_disagreement": document("sibling_disagreement", _sibling_disagreement(pairs, top_n), common + [
            "disagreement_share pools only pairs with a known joint usable time (joint_usable_h too); disagreement_h and "
            "edge_h sum every pair of the class.",
            "pair_share_median and pair_share_p90 (nearest rank 0.9) cover pairs with a non-null share.",
            "top_pairs lists pairs with a non-null disagreement_share only.",
            "A null game is its own class; null classes sort last."]),
        "edge_by_period": document("edge_by_period", _edge_by_period(string_cells, qualifying, set_unions), common + [
            "events counts events of the period with a market of every type in market_types; market_hours sums those "
            "events' markets whose type is in market_types, so a mixed set such as map_winner+series_moneyline sums "
            "both types' markets.",
            "A cell with episodes but no qualifying event (a market missing from markets) is still a row, with events 0.",
            "Events without a period (null date or week) contribute to no row of that period kind.",
            "edge_per_set_p90 is nearest rank 0.9; disagreement_h is the gross union time of the period's market sets "
            "of that market_types."]),
        "disagreement_duration_by_venue_pair": document("disagreement_duration_by_venue_pair", duration_rows, common + [
            "Durations are over selected episodes; censored durations are lower bounds, see censored_share.",
            "share_ge is the share of selected episodes with duration at or above the threshold.",
            "pair_hours sums joint usable time over the distinct (event, market set) the selected episodes are on; "
            "sets with unknown joint time are counted in pair_hours_unknown."]),
        "coverage": document("coverage", [], [
            "Counts every event, lens, book, market, market set, episode and relation in the facts, not only ok events.",
            "A null key value means the fact column is null."], coverage=coverage),
    }
    if has_settlements:
        settlement_rows = _edge_by_settlement(episodes)
        totals = {"episodes": sum(r["episodes"] for r in settlement_rows)}
        for name in ("net_sum", "actual_net_sum", "ref_executed_sum"):
            _put(totals, name, sum((Fraction(r[name + "_exact"]) for r in settlement_rows), Fraction(0)))
        documents["edge_by_settlement"] = document("edge_by_settlement", settlement_rows, [
            "Real exchange payouts; voided events are excluded. Official end is Kalshi's series close.",
            "All selected net episodes, including review; actual net sums settled normal episodes only.",
            "Late phases before the official end (or with no official end) are late_open."], totals=totals)
    return documents


def require_bound(n):
    if n > MAX_EPISODES:
        raise ValueError(f"views: {n} episodes exceed the bound of {MAX_EPISODES}")


def _edge_by_phase(episodes):
    selected = episodes.filter(pc.and_(pc.equal(episodes["kind"], "net"), episodes["selected"]))
    groups = {}
    columns = ("lens", "pairing_class", "phase", "settlement_review", "net_exact", "ref_executed_exact",
               "edge_per_set_exact", "duration_ns")
    for lens, pairing, phase, review, net, executed, edge, duration in zip(
            *(selected[c].to_pylist() for c in columns)):
        group = groups.setdefault((lens, pairing, phase),
                                  {"episodes": 0, "settlement_review_episodes": 0, "net": Fraction(0),
                                   "review": Fraction(0), "executed": Fraction(0), "edges": [], "durations": []})
        group["episodes"] += 1
        group["settlement_review_episodes"] += bool(review)
        if net is not None:
            group["review" if review else "net"] += Fraction(net)
        if not review and executed is not None:
            group["executed"] += Fraction(executed)
        if edge is not None:
            group["edges"].append(Fraction(edge))
        group["durations"].append(Fraction(duration, 10**6))
    rows = []
    for key, group in sorted(groups.items(), key=lambda item: tuple(_none_last(v) for v in item[0])):
        row = dict(zip(("lens", "pairing_class", "phase"), key), episodes=group["episodes"],
                   settlement_review_episodes=group["settlement_review_episodes"])
        for name, value in (("net_sum", group["net"]), ("settlement_review_net_sum", group["review"]),
                            ("ref_executed_sum", group["executed"]),
                            ("median_edge_per_set", median(sorted(group["edges"]))),
                            ("median_duration_ms", median(sorted(group["durations"])))):
            _put(row, name, value)
        rows.append(row)
    if "actual_net_exact" in selected.column_names:
        actuals = {}
        for e in selected.select(["lens", "pairing_class", "phase", "settlement_review", "actual_net_exact",
                                  "settlement_state"]).to_pylist():
            sums = actuals.setdefault((e["lens"], e["pairing_class"], e["phase"]), [Fraction(0), Fraction(0)])
            if e["settlement_state"] == "normal" and e["actual_net_exact"] is not None:
                sums[bool(e["settlement_review"])] += Fraction(e["actual_net_exact"])
        for row in rows:
            sums = actuals[(row["lens"], row["pairing_class"], row["phase"])]
            _put(row, "actual_net_sum", sums[0])
            _put(row, "settlement_review_actual_net_sum", sums[1])
    return rows


def _edge_by_settlement(episodes):
    selected = episodes.filter(pc.and_(pc.equal(episodes["kind"], "net"), episodes["selected"]))
    groups = {}
    columns = ("lens", "pairing_class", "phase", "after_official_end", "settlement_review", "settlement_state",
               "net_exact", "actual_net_exact", "ref_executed_exact", "edge_per_set_exact", "duration_ns")
    for lens, pairing, phase, after, review, state, net, actual, executed, edge, duration in zip(
            *(selected[c].to_pylist() for c in columns)):
        late = ("before_decided" if phase not in ("post_match", "after_leg_decided") else
                "after_official_end" if after is True else "late_open")
        g = groups.setdefault((lens, pairing, phase, late), {"episodes": 0, "settlement_review_episodes": 0,
            "unsettled_episodes": 0, "net": Fraction(0), "actual": Fraction(0), "executed": Fraction(0),
            "edges": [], "durations": []})
        g["episodes"] += 1
        g["settlement_review_episodes"] += bool(review)
        g["unsettled_episodes"] += state == "unsettled"
        g["net"] += Fraction(net) if net is not None else 0
        g["executed"] += Fraction(executed) if executed is not None else 0
        if state == "normal" and actual is not None:
            g["actual"] += Fraction(actual)
        if edge is not None:
            g["edges"].append(Fraction(edge))
        g["durations"].append(Fraction(duration, 10**6))
    rows = []
    for key, g in sorted(groups.items(), key=lambda item: tuple(_none_last(v) for v in item[0])):
        row = dict(zip(("lens", "pairing_class", "phase", "late"), key))
        for name in ("episodes", "settlement_review_episodes", "unsettled_episodes"):
            row[name] = g[name]
        for name, value in (("net_sum", g["net"]), ("actual_net_sum", g["actual"]), ("ref_executed_sum", g["executed"]),
                            ("median_edge_per_set", median(sorted(g["edges"]))),
                            ("median_duration_ms", median(sorted(g["durations"])))):
            _put(row, name, value)
        rows.append(row)
    return rows
