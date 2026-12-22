"""Frozen go / no_go / insufficient evaluator (HEDGED_MAKER_V1 §6).

Every gate compares exact integers by cross-multiplication. One call evaluates
one block; a held-out block needs the locked protocol hash. Facts unknown at replay
time (settlement and maker-fee applicability) come from an explicit evidence
document. Without it those rules fail as insufficient.
"""

import argparse
import hashlib
import sys
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from fractions import Fraction
from functools import lru_cache
from heapq import merge
from itertools import groupby
from operator import itemgetter
from pathlib import Path

from replay.economic_sdk.bounds import MAX_METADATA
from replay.preparation import digest, encoded, load_snapshot, sha
from replay.streams.protocol import array, choice, decode, obj, require, text, uint

from .output import (BASE, CELLS, DIRECTIONS, FAMILIES, MANIFEST, MS, PATHS, QUANTITY, SCENARIOS, UNIT18,
                     read_manifest, read_result, reconciler)

BLOCKS = ("development", "held_out")
EXCLUDED = "excluded_unfinished"
CAPITAL_REFERENCE = 5000 * UNIT18  # concurrent block peak per venue, report only


@dataclass(frozen=True)
class Thresholds:
    """Every §6 number. Shares are (numerator, denominator); money and size are scale 18."""

    version: int = 1
    split_sha256: str = "382eec216efbad53e3afe9d67910db69790141be2910dec4e57e7a503d325100"
    base_cell: tuple = BASE
    intermediate_cells: tuple = CELLS[1:4]
    report_only_cells: tuple = CELLS[4:]
    linkage_cells: tuple = (BASE, CELLS[3])
    main_scenario: str = "on"
    breach_reasons: tuple = ("quantity", "capital", "loss")
    event_loss: int = 30 * UNIT18
    venue_capital: int = 1000 * UNIT18
    on_time_min: tuple = (95, 100)
    late5_max: tuple = (1, 100)
    late30_max: int = 0
    imputed_max: tuple = (10, 100)
    missed_max: tuple = (1, 100)
    eligible_games_min: int = 30
    active_neutral_games_min: int = 20
    neutral_orders_min: int = 100
    neutral_filled_min: int = 500 * UNIT18
    active_pessimistic_games_min: int = 10
    linkage_min: tuple = (95, 100)
    linkage_filled_min: tuple = (95, 100)
    clean_min: tuple = (90, 100)
    concentration_max: tuple = (2, 5)
    draws: int = 10_000
    index_domain: str = "hm1:block:draw:position"
    block_codes: tuple = BLOCKS
    interval_ranks: tuple = (500, 9500)

    @property
    def sha256(self):
        return digest(asdict(self))


THRESHOLDS = Thresholds()


@dataclass(frozen=True)
class Game:
    event_id: str
    sport: str
    start: datetime
    block: str


def load_split(path, expected_sha256=THRESHOLDS.split_sha256):
    """The pinned roster as {event_id: Game}, all three blocks."""
    payload = Path(path).read_bytes()
    require(hashlib.sha256(payload).hexdigest() == expected_sha256, "split file SHA-256 does not match the pin")
    value = obj(decode(payload, MAX_METADATA), "status rule cutoff index_sha256 development held_out " + EXCLUDED)
    cutoff = _time(value["cutoff"])
    games, bundles = {}, set()
    for block in (*BLOCKS, EXCLUDED):
        for row in array(value[block]):
            obj(row, "bundle event sport start parts venues first last")
            game = Game(text(row["event"]), text(row["sport"]), _time(row["start"]), block)
            require(game.event_id not in games and text(row["bundle"]) not in bundles, "duplicate split game")
            require((game.start < cutoff) == (block == "development"), "split block/cutoff")
            games[game.event_id] = game
            bundles.add(row["bundle"])
    return games


def _time(value):
    return datetime.strptime(text(value), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def check_roster(keys, games, block):
    """Refuse anything but every run of every game of one block, exactly once."""
    require(block in BLOCKS, "unknown block")
    counts = Counter(keys)
    named = lambda items: ", ".join(sorted(map(str, items))[:5])  # noqa: E731
    events = {key[0] for key in counts}
    unknown = events - games.keys()
    require(not unknown, f"games not in the split: {named(unknown)}")
    excluded = {e for e in events if games[e].block == EXCLUDED}
    require(not excluded, f"excluded games: {named(excluded)}")
    other = {e for e in events if games[e].block != block}
    require(not other, f"blocks are never pooled; not in {block}: {named(other)}")
    repeated = [key for key, count in counts.items() if count > 1]
    require(not repeated, f"duplicate results: {named(repeated)}")
    roster = sorted(e for e, game in games.items() if game.block == block)
    require(roster, "empty block")
    missing = {(e, d, s, c) for e in roster for d in DIRECTIONS for s in SCENARIOS for c in CELLS} - counts.keys()
    require(not missing, f"{len(missing)} missing results: {named(missing)}")
    return roster


def check_protocol(payload, protocol, locked, block):
    """The protocol bytes must hash to the manifests' pin and cover split and thresholds."""
    if locked is not None:
        require(sha(locked) == protocol, "results do not bind the locked protocol")
    require(block != "held_out" or locked is not None, "held-out results need the locked protocol hash")
    require(hashlib.sha256(payload).hexdigest() == protocol, "protocol document does not match the results")
    value = decode(payload, MAX_METADATA)
    require(type(value) is dict, "protocol document")
    require(value.get("thresholds_sha256") == THRESHOLDS.sha256, "protocol does not cover these thresholds")
    require(value.get("split_sha256") == THRESHOLDS.split_sha256, "protocol does not cover this split")
    return value


def parse_evidence(value, games, block):
    """Facts unknown at replay time, as {event_id: row}.

    ``{version,events}`` with events ``{event_id,settlement_verified,maker_scenario,
    maker_evidence_sha256}``; the last two are both null without dated fee evidence.
    """
    obj(value, "version events")
    require(type(value["version"]) is int and value["version"] == 1, "evidence version")
    events = {}
    for row in array(value["events"]):
        obj(row, "event_id settlement_verified maker_scenario maker_evidence_sha256")
        event = text(row["event_id"])
        require(event in games and games[event].block == block and event not in events, "evidence game")
        require(type(row["settlement_verified"]) is bool, "evidence flag")
        require((row["maker_scenario"] is None) == (row["maker_evidence_sha256"] is None), "maker fee evidence")
        if row["maker_scenario"] is not None:
            choice(row["maker_scenario"], " ".join(SCENARIOS))
            sha(row["maker_evidence_sha256"])
        events[event] = row
    return events


@lru_cache(maxsize=8)
def draw_indices(block, games, draws=THRESHOLDS.draws):
    """One tuple of event positions per draw, shared by every path and cell."""
    new = hashlib.sha256
    return tuple(tuple(int.from_bytes(new(f"hm1:{block}:{draw}:{position}".encode("ascii")).digest(), "big") % games
                       for position in range(games)) for draw in range(draws))


@lru_cache(maxsize=1024)
def interval(block, values, draws=THRESHOLDS.draws, ranks=THRESHOLDS.interval_ranks):
    """Central interval of the event mean as exact fractions; values follow sorted event IDs."""
    get = values.__getitem__
    sums = sorted(sum(map(get, row)) for row in draw_indices(block, len(values), draws))
    return tuple(Fraction(sums[rank - 1], len(values)) for rank in ranks)


def concurrent_capital(results):
    """{path: {venue: peak}} of capital summed over events, streaming every log once.

    Same rule as ``risk.concurrent_peak``: changes at one timestamp count at their high.
    """
    used, total, peak = {}, Counter(), Counter()

    def rows(event, result):
        return ((now, event, *rest) for now, *rest in result.capital())

    streams = [rows(event, result) for event, result in enumerate(results)]
    for _, group in groupby(merge(*streams, key=itemgetter(0)), key=itemgetter(0)):
        high = Counter(total)
        for _, event, path, venue, top, end in group:
            before, key = used.get((event, path, venue), 0), (path, venue)
            high[key] += max(top, before) - before
            total[key] += end - before
            used[event, path, venue] = end
        for key, value in high.items():
            peak[key] = max(peak[key], value)
    return {path: {venue: peak[path, venue] for venue in QUANTITY} for path in PATHS}


def _label(cell):
    return "/".join(str(ns // MS) for ns in cell)


def _show(value):
    """Integers and fractions as strings, so nothing is rounded in the report."""
    if type(value) is int or type(value) is Fraction:
        return str(value)
    if isinstance(value, dict):
        return {k: _show(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_show(v) for v in value]
    return value


class _Rules:
    def __init__(self):
        self.rows = []

    def add(self, rule, effect, passed, observed, threshold, cell=None, path=None):
        self.rows.append(dict(rule=rule, effect=effect, passed=passed, observed=_show(observed),
                              threshold=_show(threshold), cell=None if cell is None else _label(cell), path=path))

    def share(self, rule, effect, part, whole, limit, at_least, *where):
        """part/whole against limit, exactly. An empty whole passes only with an empty part."""
        left, right = part * limit[1], whole * limit[0]
        self.add(rule, effect, left >= right if at_least else left <= right,
                 dict(part=part, whole=whole), (">= " if at_least else "<= ") + f"{limit[0]}/{limit[1]}", *where)

    def verdict(self):
        failed = {row["effect"] for row in self.rows if not row["passed"]}
        if "breach" in failed:
            return "no_go"
        if "evidence" in failed:
            return "insufficient"
        return "no_go" if failed else "go"


def _sum(values):
    values = list(values)
    return None if None in values else sum(values)


def _direction(direction, runs, roster, counted, games, block, events, t):
    """``roster`` is the whole block; ``counted`` its eligible games, inactive ones at zero."""
    # Only make_k pays a Kalshi maker fee, so only it follows the dated evidence per game.
    scenario = {e: (events.get(e, {}).get("maker_scenario") or t.main_scenario)
                if direction == "make_k" else t.main_scenario for e in roster}
    result = {(e, cell): runs[e, direction, scenario[e], cell] for e in roster for cell in CELLS}

    def rows(cell, path, family="event", mode="policy"):
        return [result[e, cell].summaries[path, mode, family] for e in counted]

    neutral = (t.base_cell, *t.intermediate_cells)
    gated = [(t.base_cell, p) for p in PATHS] + [(cell, "N") for cell in t.intermediate_cells]
    rules = _Rules()
    for where in gated:
        cell, path = where
        summaries = rows(cell, path)
        total = lambda name: sum(s[name] for s in summaries)  # noqa: B023, E731
        found = Counter()
        for e, s in zip(counted, summaries):
            for reason in t.breach_reasons:
                found[reason] += result[e, cell].breaches.get(path, {}).get(reason, 0)
            # Peaks catch a breach the policy failed to record.
            found["loss_peak"] += max(s["peak_loss"], s["peak_stress"]) > t.event_loss
            found["capital_peak"] += max(s["peak_capital"]) > t.venue_capital
        rules.add("hard_limits", "breach", not found.total(), dict(sorted(found.items())), 0, *where)
        filled = total("filled")
        rules.share("paired_within_2s", "timing", total("on_time"), filled, t.on_time_min, True, *where)
        rules.share("unresolved_5s", "timing", total("late5"), filled, t.late5_max, False, *where)
        rules.add("unresolved_30s", "timing", total("late30") <= t.late30_max, total("late30"), t.late30_max, *where)
        unknown = [e for e, s in zip(counted, summaries) if s["incomplete"] or s["net"] is None]
        rules.add("known_exposure", "evidence", not unknown, unknown, 0, *where)
        rules.add("complete_execution", "evidence", not total("pending"), total("pending"), 0, *where)
        unmarked = [e for e, s in zip(counted, summaries)
                    if s["unattributed"] or result[e, cell].unattributed_results.get(path, 0)]
        rules.add("complete_attribution", "evidence", not unmarked, unmarked, 0, *where)
        if path == "N":
            rules.share("imputed_share", "evidence", total("imputed"), filled, t.imputed_max, False, *where)
            rules.share("missed_share", "evidence", total("missed"), filled, t.missed_max, False, *where)
            active = sum(s["filled"] > 0 for s in summaries)
            rules.add("active_games", "evidence", active >= t.active_neutral_games_min, active,
                      t.active_neutral_games_min, *where)
            rules.add("filled_orders", "evidence", total("filled_orders") >= t.neutral_orders_min,
                      total("filled_orders"), t.neutral_orders_min, *where)
            rules.add("filled_units", "evidence", filled >= t.neutral_filled_min, filled, t.neutral_filled_min, *where)
        elif path == "P":
            active = sum(s["filled"] > 0 for s in summaries)
            rules.add("active_games", "evidence", active >= t.active_pessimistic_games_min, active,
                      t.active_pessimistic_games_min, *where)

    rules.add("eligible_games", "evidence", len(counted) >= t.eligible_games_min, len(counted), t.eligible_games_min)
    unverified = [e for e in counted if not events.get(e, {}).get("settlement_verified", False)]
    rules.add("settlement_verified", "evidence", not unverified, unverified, 0)
    if direction == "make_k":
        undated = [e for e in counted if events.get(e, {}).get("maker_scenario") is None]
        rules.add("maker_fee_evidence", "evidence", not undated, undated, 0)

    # Quoted markets are the admitted ones on the maker venue, so native volumes add up.
    maker = DIRECTIONS[direction][0]
    quoted = {(e, market): row for e in counted for market, row in result[e, BASE].coverage.items()
              if row[3] is None and row[1] and market.split(":")[0] == maker}
    below = {key for key, (_, prints, linked, _) in quoted.items()
             if linked * t.linkage_min[1] < prints * t.linkage_min[0]}
    prints, linked = (sum(row[i] for row in quoted.values()) for i in (1, 2))
    for cell in t.linkage_cells:
        summaries = rows(cell, "N")
        filled = sum(s["filled"] for s in summaries)
        rules.share("clean_size", "evidence", filled - sum(s["flagged"] for s in summaries), filled,
                    t.clean_min, True, cell, "N")
        rules.share("print_linkage", "evidence", linked, prints, t.linkage_min, True, cell, "N")
        # A market without prints has shown no linkage, so its (imputed) fills do not count.
        good = sum(size for e in counted for market, size in result[e, cell].filled_by_market.get("N", {}).items()
                   if (e, market) in quoted and (e, market) not in below)
        rules.share("filled_in_linked_markets", "evidence", good, filled, t.linkage_filled_min, True, cell, "N")

    performance = {}
    for cell in CELLS:
        for path in PATHS:
            nets = tuple(s["net"] for s in rows(cell, path))
            total = _sum(nets)
            performance[cell, path] = nets, total, None if total is None or not nets else interval(
                block, nets, t.draws, t.interval_ranks)
    nets, total, bounds = performance[t.base_cell, "N"]
    known = total is not None and bool(nets)
    rules.add("neutral_total", "performance", known and total > 0, total, "> 0", t.base_cell, "N")
    rules.add("neutral_interval", "performance", known and bounds[0] > 0, bounds and bounds[0], "> 0", t.base_cell, "N")
    rules.add("concentration", "performance",
              known and t.concentration_max[1] * max(nets) <= t.concentration_max[0] * total,
              dict(max=max(nets), sum=total) if known else None,
              f"{t.concentration_max[1]} * max <= {t.concentration_max[0]} * sum", t.base_cell, "N")
    for cell, path in ((t.base_cell, "P"), *((c, "N") for c in t.intermediate_cells)):
        value = performance[cell, path][1]
        rules.add("nonnegative_total", "performance", value is not None and value >= 0, value, ">= 0", cell, path)

    def leave_out(group, nets):
        labels = [group(games[e]) for e in counted]
        return {name: _sum(net for label, net in zip(labels, nets) if label != name) for name in sorted(set(labels))}

    concurrent = {cell: concurrent_capital(result[e, cell] for e in roster) for cell in CELLS}
    cells = []
    for (cell, path), (nets, total, bounds) in performance.items():
        summaries = rows(cell, path)
        cells.append(dict(
            cell=_label(cell), path=path, gated=(cell, path) in gated, total=total,
            mean=None if total is None or not nets else Fraction(total, len(nets)), interval90=bounds,
            conditional_total=sum(s["conditional"] for s in summaries),
            without_imputed_total=_sum(s["without_imputed"] for s in summaries),
            families={f: _sum(s["net"] for s in rows(cell, path, f)) for f in FAMILIES[:3]},
            active_games=sum(s["filled"] > 0 for s in summaries),
            **{name: sum(s[name] for s in summaries) for name in (
                "filled_orders", "filled", "paired", "on_time", "exited", "held", "pending", "imputed", "missed",
                "flagged", "late5", "late30", "raw5", "raw30", "restarts", "excluded_ns", "overruns")},
            breaches=dict(sorted(sum((result[e, cell].breaches.get(path, Counter()) for e in counted),
                                     Counter()).items())),
            peak_event_capital={v: max((s["peak_capital"][i] for s in summaries), default=0)
                                for i, v in enumerate(QUANTITY)},
            concurrent_block_capital=concurrent[cell][path],
            leave_one_sport_out=leave_out(lambda g: g.sport, nets),
            leave_one_start_hour_out=leave_out(lambda g: g.start.strftime("%Y-%m-%dT%H"), nets)))
    return _show(dict(
        verdict=rules.verdict(), failed=[r for r in rules.rows if not r["passed"]], rules=rules.rows, cells=cells,
        event_net=dict(zip(counted, performance[t.base_cell, "N"][0])),
        unhedged={p: _sum(s["net"] for s in rows(t.base_cell, p, mode="unhedged")) for p in PATHS},
        scenario_totals={s: {p: _sum(runs[e, direction, s, t.base_cell].summaries[p, "policy", "event"]["net"]
                                     for e in counted) for p in PATHS} for s in SCENARIOS},
        markets_below_linkage=[[*key, *quoted[key][1:3]] for key in sorted(below)]))


def evaluate(results, games, block, *, protocol, evidence=None, locked_protocol=None):
    """Decide both directions of one block from reconciled ``Result`` objects.

    ``protocol`` is the exact bytes of the frozen protocol document.
    """
    require(block in BLOCKS, "unknown block")
    results = list(results)
    pin = _one_protocol(r.manifest for r in results)
    check_protocol(protocol, pin, locked_protocol, block)
    roster = check_roster([r.key for r in results], games, block)
    require(all(r.reconciled for r in results), "results without an independent money reconciliation")
    events = {} if evidence is None else parse_evidence(evidence, games, block)
    runs = {r.key: r for r in results}
    public = {}  # coverage and eligibility come from the tape, so all runs of a game agree
    for r in results:
        fact = r.coverage, r.summaries["N", "policy", "event"]["eligible"]
        require(public.setdefault(r.key[0], fact) == fact, "public facts differ between runs: " + r.key[0])
    counted = [e for e in roster if public[e][1]]
    excluded = Counter(row[3] for e in roster for row in public[e][0].values() if row[3] is not None)
    t = THRESHOLDS
    return dict(
        version=1, block=block, games=len(roster), eligible_games=len(counted),
        ineligible=sorted(set(roster) - set(counted)), excluded_markets=dict(sorted(excluded.items())),
        protocol_sha256=pin, thresholds_sha256=t.sha256, thresholds=_show(asdict(t)),
        capital_reference=str(CAPITAL_REFERENCE),
        evidence_sha256=None if evidence is None else digest(evidence),
        results_sha256=digest(sorted(r.manifest_sha256 for r in results)),
        directions={d: _direction(d, runs, roster, counted, games, block, events, t) for d in DIRECTIONS},
        qualifiers=["RESEARCH_ONLY", "NORMAL_RESOLUTION_FLOOR", "NO_LIVE_TRADING_AUTHORIZATION"])


def _one_protocol(manifests):
    pins = {m["protocol_sha256"] for m in manifests}
    require(pins, "no results")
    require(len(pins) == 1, "results bind more than one protocol")
    return pins.pop()


def _document(path):
    with path.open("rb") as stream:
        return stream.read(MAX_METADATA + 1)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--split", required=True, type=Path)
    parser.add_argument("--block", required=True, choices=BLOCKS)
    parser.add_argument("--results", required=True, type=Path, help="tree holding one directory per run")
    parser.add_argument("--protocol", required=True, type=Path,
                        help="frozen protocol; its snapshots object pins {event_id: sha256}")
    parser.add_argument("--snapshots", required=True, type=Path,
                        help="JSON {event_id: prepared snapshot directory}")
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--locked-protocol", help="required to open the held-out block")
    args = parser.parse_args(argv)
    require(args.block != "held_out" or args.locked_protocol is not None,
            "held-out results need the locked protocol hash")
    games = load_split(args.split)
    # Bind every manifest before any row is opened.
    found = [(read_manifest(path.parent), path.parent) for path in args.results.resolve().rglob(MANIFEST)]
    found.sort(key=lambda item: (item[0]["event_id"], str(item[1])))
    protocol = _document(args.protocol)
    pinned = check_protocol(protocol, _one_protocol(m for m, _ in found), args.locked_protocol, args.block)
    roster = check_roster([(m["event_id"], m["direction"], m["scenario"], (int(m["maker_ns"]), int(m["hedge_ns"])))
                           for m, _ in found], games, args.block)
    pins, places = pinned.get("snapshots"), decode(_document(args.snapshots), MAX_METADATA)
    require(type(pins) is dict and type(places) is dict and set(roster) <= pins.keys() & places.keys(),
            "snapshot pin or directory missing")
    evidence = None if args.evidence is None else decode(_document(args.evidence), MAX_METADATA)

    @lru_cache(maxsize=1)  # results are sorted by game
    def money(event):
        return reconciler(load_snapshot(places[event], expected_sha256=sha(pins[event])))

    report = evaluate((read_result(root, reconcile=money(m["event_id"])) for m, root in found), games, args.block,
                      protocol=protocol, evidence=evidence, locked_protocol=args.locked_protocol)
    sys.stdout.buffer.write(encoded(report) + b"\n")


if __name__ == "__main__":
    main()
