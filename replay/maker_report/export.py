"""Write the closed browser report from verified runs and evaluator output (see README.md).

Totals are plain sums of verified integers over eligible games, the evaluator's own
population. Verdicts, gates and intervals are copied from its report. Where both exist
they must agree or the export stops.
"""

import hashlib
import os
from collections import Counter, defaultdict
from fractions import Fraction
from itertools import product
from pathlib import Path

from replay.preparation import digest, encoded
from replay.strategies.hedged_maker.accounting import FEES, GROSS
from replay.strategies.hedged_maker.evaluate import BLOCKS, CAPITAL_REFERENCE, THRESHOLDS
from replay.strategies.hedged_maker.output import (BASE, CELLS, DIRECTIONS, FAMILIES, MS, PATHS, QUANTITY, SCENARIOS)
from replay.strategies.hedged_maker.risk import CAPITAL, EVENT_QTY, HARD_LOSS, MARKET_QTY, ORDER_QTY, STOP_LOSS
from replay.streams.protocol import choice, decode, obj, require

from . import VERSION
from .collect import dec, hedge_time, merge_stages, notice_row, ratio, stage_rows, stage_table
from .observed import Observed, moves

COMBOS = tuple(product(DIRECTIONS, SCENARIOS, CELLS, PATHS))
SIZES = "filled paired on_time exited held pending imputed missed flagged late5 late30 raw5 raw30".split()
COUNTS = "orders filled_orders restarts overruns".split()
MONEY = [*GROSS, "residual_floor", *FEES, "conditional"]
KNOWN = ["net", "without_imputed"]  # null when some exposure is unknown
SOURCES = ("replay", "bench", "synthetic")
VENUES = tuple(QUANTITY)

SUMMARY = ["late_paired", *SIZES, *COUNTS, *MONEY, *KNOWN]
GAME_COLUMNS = ["game", "eligible", *SUMMARY, "incomplete", "on_time_share", "peak_loss", "peak_stress",
                "peak_capital_kalshi", "peak_capital_polymarket", "stops", "breaches", "linked_share",
                *(f"{name}_{family}" for family in FAMILIES[:3] for name in ("net", "conditional", "filled", "orders"))]
OVERVIEW_COLUMNS = ["direction", "scenario", "cell", "path", "net", "conditional", "unknown_games", "active_games",
                    "orders", "filled_orders", "filled", "paired", "on_time", "exited", "held", "pending", "fees",
                    "stops", "breaches"]

RUN_COLUMNS = "direction scenario cell path net conditional orders filled_orders filled on_time incomplete".split()


def cell_name(cell):
    return f"{cell[0] // MS}-{cell[1] // MS}"


def figures(summary):
    """One verified summary as display decimals. Null stays null."""
    row = {name: dec(summary[name]) for name in (*SIZES, *MONEY, *KNOWN)}
    row["late_paired"] = dec(summary["paired"] - summary["on_time"])
    return row | {name: summary[name] for name in COUNTS}


def total(summaries):
    """Sum over games. One unknown net makes the sum unknown, as the evaluator has it."""
    row = {name: sum(s[name] for s in summaries) for name in (*SIZES, *COUNTS, *MONEY)}
    for name in KNOWN:
        values = [s[name] for s in summaries]
        row[name] = None if None in values else sum(values)
    return row


def shares(row):
    """How posted orders and filled contracts ended, as rounded shares."""
    out = {name: ratio(row[name], row["filled"]) for name in ("on_time", "paired", "exited", "held", "pending")}
    return out | dict(late_paired=ratio(row["paired"] - row["on_time"], row["filled"]),
                      orders_filled=ratio(row["filled_orders"], row["orders"]))


def thin(path, eligible, active, row):
    """Which of the study's own minimums (spec §6) this sample misses, by name."""
    t = THRESHOLDS
    games = t.active_pessimistic_games_min if path == "P" else t.active_neutral_games_min
    checks = dict(eligible_games=eligible >= t.eligible_games_min, active_games=active >= games,
                  filled_orders=row["filled_orders"] >= t.neutral_orders_min,
                  filled_units=row["filled"] >= t.neutral_filled_min)
    return [name for name, enough in checks.items() if not enough]


def slug(event_id):
    """A file-safe name for one game."""
    return hashlib.sha256(event_id.encode()).hexdigest()[:16]


class Slice:
    """One direction, fee scenario, latency cell and fill bound, summed over one block."""

    def __init__(self):
        self.games = {}     # event -> {family: summary}
        self.unhedged = {}  # event -> event summary
        self.stages, self.resolved, self.observed = {}, [], Observed()
        self.notices, self.linkage = [], {}


class Report:
    """Collects games one at a time; ``finish`` writes everything that spans games."""

    def __init__(self, out, games, source, *, labels=None):
        self.out, self.games, self.labels = Path(out), games, labels or {}
        choice(source["kind"], " ".join(SOURCES))
        self.source = source
        require(not self.out.exists(), "existing report directory")
        self.root = self.out.with_name(self.out.name + ".partial")
        require(not self.root.exists(), f"unfinished report from an earlier run: remove {self.root.name}")
        self.root.mkdir(parents=True)
        self.slices = defaultdict(Slice)
        self.rows, self.manifests, self.protocols, self.files = {}, defaultdict(list), set(), {}

    # -- one game -----------------------------------------------------------------------
    def add(self, event, runs):
        """``runs``: every (direction, scenario, cell) of one game as a collect.Run."""
        game, key = self.games[event.event_id], slug(event.event_id)
        require(set(runs) == set(product(DIRECTIONS, SCENARIOS, CELLS)), "a game needs all twenty runs")
        require(event.event_id not in self.rows, "duplicate game")
        require(game.block in BLOCKS, "games outside both blocks have no place in a report")
        first = runs["make_pm", "on", BASE].result
        eligible = first.summaries["N", "policy", "event"]["eligible"]
        for run in runs.values():
            require((run.result.coverage, run.result.summaries["N", "policy", "event"]["eligible"])
                    == (first.coverage, eligible), "public facts differ between runs")
            self.manifests[game.block].append(run.result.manifest_sha256)
            self.protocols.add(run.result.manifest["protocol_sha256"])
        start = event.start
        incomplete = set()
        table = []
        for (direction, scenario, cell), run in runs.items():
            name = f"{direction}.{scenario}.{cell_name(cell)}"
            paths = {}
            for path in PATHS:
                got, families = run.result.summaries, {}
                for family in FAMILIES:
                    families[family] = got[path, "policy", family]
                summary = families["event"]
                if summary["incomplete"]:
                    incomplete.add(direction)
                notices = [notice_row(t, kind, body, start or 0) for t, kind, body in run.notices[path]]
                unhedged = got.get((path, "unhedged", "event"))
                self._collect(game, direction, scenario, cell, path, run, families, unhedged, notices)
                quoting, observed = {f: run.result.quoting[path, f] for f in FAMILIES[:3]}, Observed()
                observed.add(event.event_id, run.episodes[path], quoting, families)
                seen = observed.body(path)
                shown = figures(summary)
                table.append([direction, scenario, cell_name(cell), path, *(shown[c] for c in RUN_COLUMNS[4:-1]),
                              summary["incomplete"]])
                paths[path] = dict(
                    summary=shown | self._risk(summary), shares=shares(summary), incomplete=summary["incomplete"],
                    families={f: figures(families[f]) for f in FAMILIES[:3]},
                    unhedged=unhedged and dict(net=dec(unhedged["net"]), conditional=dec(unhedged["conditional"])),
                    **{name: seen[name] for name in ("quoting", "quote_blocks", "hedge_blocks")}, notices=notices,
                    excluded_s=dec(summary["excluded_ns"], 9),
                    stages=stage_rows(stage_table(run.episodes[path])),
                    hedge_time=hedge_time([r for e in run.episodes[path] for r in e["resolved"]]),
                    voids=[dict(kalshi=k, polymarket=p, worst=dec(low), best=dec(high), worst_outcome=where,
                                change=dec(change)) for k, p, low, high, where, change in summary["voids"]],
                    capital={v: [dec(x) for x in run.capital[path][v]] for v in VENUES},
                    orders=[_order(e, start or 0, event) for e in run.episodes[path]])
            self._write(f"games/{key}/{name}.json", "run", game=event.event_id, direction=direction, scenario=scenario,
                        cell=cell_name(cell), manifest_sha256=run.result.manifest_sha256, paths=paths)
        markets, excluded = self._markets(event, first)
        label = self.labels.get(event.event_id) or " v ".join(event.participants) or event.event_id
        problems = [f"unknown_{d}" for d in sorted(incomplete)] + ([] if eligible else ["ineligible"])
        self.rows[event.event_id] = dict(id=event.event_id, key=key, label=label, sport=game.sport,
                                         start=game.start.strftime("%Y-%m-%dT%H:%M:%SZ"), block=game.block,
                                         eligible=eligible, problems=problems)
        self._write(f"games/{key}/game.json", "game", **self.rows[event.event_id],
                    window=None if start is None else dict(start_ns=str(start), end_ns=str(event.end),
                                                           seconds=dec(event.end - start, 9)),
                    columns=RUN_COLUMNS, runs=table, markets=markets, excluded_markets=excluded)

    def _collect(self, game, direction, scenario, cell, path, run, families, unhedged, notices):
        part = self.slices[game.block, direction, scenario, cell, path]
        event = game.event_id
        part.games[event] = families
        maker = DIRECTIONS[direction][0]
        part.linkage[event] = {m: row[1:3] for m, row in run.result.coverage.items()
                               if row[3] is None and row[1] and m.split(":")[0] == maker}
        part.notices += [dict(game=event, **n) for n in notices]
        if not families["event"]["eligible"]:
            return
        if unhedged:
            part.unhedged[event] = unhedged
        merge_stages(part.stages, stage_table(run.episodes[path]))
        part.resolved += [r for e in run.episodes[path] for r in e["resolved"]]
        part.observed.add(event, run.episodes[path], {f: run.result.quoting[path, f] for f in FAMILIES[:3]}, families)

    @staticmethod
    def _risk(summary):
        return dict(peak_loss=dec(summary["peak_loss"]), peak_stress=dec(summary["peak_stress"]),
                    **{f"peak_capital_{v}": dec(summary["peak_capital"][i]) for i, v in enumerate(VENUES)})

    def _markets(self, event, result):
        admitted = {m for m, row in result.coverage.items() if row[3] is None}
        pairs = event.pairs(result.manifest["shape_id"], admitted)
        rows = []
        for market in sorted(admitted):
            family, prints, linked, _ = result.coverage[market]
            venue, _, native = market.partition(":")
            unit = QUANTITY[venue]
            names = [x for x in event.markets.get(market, {}).get("outcome_labels") or () if type(x) is str]
            rows.append(dict(id=market, venue=venue, family=family, native=native, outcomes=names,
                             pair=pairs.get(market), prints=dec(prints * unit), linked=dec(linked * unit),
                             linked_share=ratio(linked, prints),
                             below=_below(prints, linked)))
        excluded = Counter((row[0] or "other", market.split(":")[0], row[3]) for market, row in result.coverage.items()
                           if row[3] is not None)
        return rows, [dict(family=f, venue=v, reason=r, markets=n) for (f, v, r), n in sorted(excluded.items())]

    # -- the whole block ------------------------------------------------------------------
    def finish(self, evaluations=()):
        """``evaluations``: evaluator documents, at most one per block."""
        require(self.rows, "no games")
        require(len(self.protocols) == 1, "results bind more than one protocol")
        protocol, reports = self.protocols.pop(), {}
        for report in evaluations:
            block = self._bound(report, protocol)
            require(block not in reports, "one evaluation per block")
            reports[block] = report
        blocks = []
        for block in BLOCKS:
            known = [g for g in self.games.values() if g.block == block]
            shown = sorted(e for e, row in self.rows.items() if row["block"] == block)
            require(block != "held_out" or not shown or block in reports, "held-out games need their evaluation")
            counted = [e for e in shown if self.rows[e]["eligible"]]
            overview = [self._slice(block, combo, counted, shown) for combo in COMBOS] if shown else []
            report = reports.get(block)
            blocks.append(dict(
                block=block, games_in_block=len(known), games_shown=len(shown), games_eligible=len(counted),
                evaluated=report is not None, verdicts=self._decision(block, report, counted) if report else None,
                overview=overview))
        self._write("index.json", "index", strategy="hedged_maker", source=self.source, protocol_sha256=protocol,
                    thresholds_sha256=THRESHOLDS.sha256, limits=dict(
                        order=dec(ORDER_QTY, 6), market=dec(MARKET_QTY, 6), event=dec(EVENT_QTY, 6),
                        loss=dec(HARD_LOSS), stop_loss=dec(STOP_LOSS), venue_capital=dec(CAPITAL),
                        block_capital_reference=dec(CAPITAL_REFERENCE)),
                    minimums=dict(eligible_games=THRESHOLDS.eligible_games_min,
                                  active_games=THRESHOLDS.active_neutral_games_min,
                                  active_games_pessimistic=THRESHOLDS.active_pessimistic_games_min,
                                  filled_orders=THRESHOLDS.neutral_orders_min,
                                  filled_units=dec(THRESHOLDS.neutral_filled_min)),
                    overview_columns=OVERVIEW_COLUMNS, blocks=blocks,
                    games=sorted(self.rows.values(), key=lambda g: (g["start"], g["id"])))
        self._raw("manifest.json", dict(version=VERSION, kind="maker_report_manifest", files=dict(sorted(
            self.files.items()))))
        _sync(self.root)
        self.root.rename(self.out)
        _sync(self.out.parent)
        return self.out

    def _bound(self, report, protocol):
        """Refuse an evaluator document that does not describe exactly these runs."""
        require(type(report.get("version")) is int and report["version"] == 1, "evaluation version")
        block = choice(report["block"], " ".join(BLOCKS))
        require(report["protocol_sha256"] == protocol, "evaluation protocol")
        require(report["thresholds_sha256"] == THRESHOLDS.sha256, "evaluation thresholds")
        require(report["results_sha256"] == digest(sorted(self.manifests[block])),
                "evaluation does not cover exactly these results")
        return block

    def _slice(self, block, combo, counted, shown):
        direction, scenario, cell, path = combo
        part = self.slices[(block, *combo)]
        events = [part.games[e]["event"] for e in counted]
        sums = {f: total([part.games[e][f] for e in counted]) for f in FAMILIES}
        stops = Counter((n["game"], n["kind"]) for n in part.notices)
        rows = []
        for event in shown:
            families, summary = part.games[event], part.games[event]["event"]
            linked = part.linkage[event].values()
            row = figures(summary) | self._risk(summary) | dict(
                game=event, eligible=summary["eligible"], incomplete=summary["incomplete"],
                on_time_share=ratio(summary["on_time"], summary["filled"]), stops=stops[event, "stop"],
                breaches=stops[event, "breach"],
                linked_share=ratio(sum(x[1] for x in linked), sum(x[0] for x in linked)))
            for family in FAMILIES[:3]:
                shown_family = figures(families[family])
                row |= {f"{name}_{family}": shown_family[name] for name in ("net", "conditional", "filled", "orders")}
            rows.append([row[c] for c in GAME_COLUMNS])
        sports = defaultdict(list)
        for event in counted:
            sports[self.games[event].sport].append(part.games[event]["event"])
        whole, active = sums["event"], sum(s["filled"] > 0 for s in events)
        self._write(f"slices/{block}/{direction}.{scenario}.{cell_name(cell)}.{path}.json", "slice", block=block,
                    direction=direction, scenario=scenario, cell=cell_name(cell), path=path,
                    games_shown=len(shown), games_counted=len(counted),
                    active_games=active, thin=thin(path, len(counted), active, whole), shares=shares(whole),
                    net_per_game=None if whole["net"] is None or not counted else dec(
                        round(Fraction(whole["net"], len(counted)))),
                    totals={f: figures(s) for f, s in sums.items()},
                    sports=[dict(sport=s, games=len(v), active_games=sum(x["filled"] > 0 for x in v),
                                 **figures(total(v))) for s, v in sorted(sports.items())],
                    unhedged={k: dec(v) for k, v in total([part.unhedged[e] for e in counted]).items()
                              if k in ("net", "conditional")} if cell == BASE else None,
                    stages=stage_rows(part.stages), hedge_time=hedge_time(part.resolved),
                    **part.observed.body(path),
                    risk=self._block_risk(part, counted), quality=self._quality(part, counted, whole, direction),
                    notices=sorted(part.notices, key=lambda n: (n["game"], Fraction(n["at"]))),
                    columns=GAME_COLUMNS, games=rows)
        fees = sum(whole[f] for f in FEES)
        row = figures(whole) | dict(direction=direction, scenario=scenario, cell=cell_name(cell), path=path,
                                    fees=dec(fees), unknown_games=sum(s["incomplete"] for s in events),
                                    active_games=active,
                                    stops=sum(n["kind"] == "stop" for n in part.notices),
                                    breaches=sum(n["kind"] == "breach" for n in part.notices))
        return [row[c] for c in OVERVIEW_COLUMNS]

    @staticmethod
    def _block_risk(part, counted):
        """Worst game per limit and the nine void scenarios, floors added game by game."""
        voids = []
        for n in range(9 if counted else 0):
            cells = [(part.games[e]["event"]["voids"][n], e) for e in counted]
            worst = min(cells, key=lambda x: (x[0][5], x[1]))
            voids.append(dict(kalshi=cells[0][0][0], polymarket=cells[0][0][1], total=dec(sum(v[2] for v, _ in cells)),
                              change=dec(sum(v[5] for v, _ in cells)), worst_game=worst[1],
                              worst_change=dec(worst[0][5])))
        top = {}
        for name, get in (("loss", lambda s: s["peak_loss"]), ("stress", lambda s: s["peak_stress"]),
                          *((f"capital_{v}", lambda s, i=i: s["peak_capital"][i]) for i, v in enumerate(VENUES))):
            best = max(((get(part.games[e]["event"]), e) for e in counted), default=None)
            top[name] = best and dict(value=dec(best[0]), game=best[1])
        return dict(peaks=top, voids=voids)

    @staticmethod
    def _quality(part, counted, whole, direction):
        rows = [(e, m, *row) for e in counted for m, row in part.linkage[e].items()]
        unit = QUANTITY[DIRECTIONS[direction][0]]
        prints, linked = (sum(row[i] for row in rows) for i in (2, 3))
        filled = whole["filled"]
        return dict(
            unknown_games=[e for e in counted if part.games[e]["event"]["incomplete"]],
            imputed_share=ratio(whole["imputed"], filled), missed_share=ratio(whole["missed"], filled),
            flagged_share=ratio(whole["flagged"], filled), prints=dec(prints * unit), linked=dec(linked * unit),
            linked_share=ratio(linked, prints), markets_with_prints=len(rows),
            markets_below=[dict(game=e, market=m, linked_share=ratio(b, a)) for e, m, a, b in rows if _below(a, b)])

    # -- the evaluator's document -----------------------------------------------------------
    def _decision(self, block, report, counted):
        require(report["eligible_games"] == len(counted), "evaluation eligibility")
        directions, verdicts = {}, {}
        for direction in DIRECTIONS:
            got = report["directions"][direction]
            scenario = self._agree(block, direction, got)
            gates = [_gate(rule) for rule in got["rules"]]
            decisive = _decisive(got["verdict"], gates)
            for gate in gates:
                gate["decided"] = gate["effect"] in decisive and not gate["passed"]
            failed = Counter(g["effect"] for g in gates if not g["passed"])
            verdicts[direction] = dict(verdict=got["verdict"], stopped_by=decisive[0] if decisive else None,
                                       failed=dict(sorted(failed.items())))
            directions[direction] = dict(
                **verdicts[direction], scenario=scenario, gates=gates,
                performance=[dict(cell=c["cell"].replace("/", "-"), path=c["path"], gated=c["gated"],
                                  total=dec(_int(c["total"])), mean=_fraction(c["mean"]),
                                  low=_fraction(c["interval90"] and c["interval90"][0]),
                                  high=_fraction(c["interval90"] and c["interval90"][1]),
                                  concurrent_capital={v: dec(int(x)) for v, x in c["concurrent_block_capital"].items()})
                             for c in got["cells"]],
                leave_one_out=dict(
                    sport=[dict(left_out=k, total=dec(_int(v))) for k, v in _base(got)["leave_one_sport_out"].items()],
                    start_hour=[dict(left_out=k, total=dec(_int(v)))
                                for k, v in _base(got)["leave_one_start_hour_out"].items()]))
        self._write(f"decision/{block}.json", "decision", block=block, report_sha256=digest(report),
                    results_sha256=report["results_sha256"], evidence_sha256=report["evidence_sha256"],
                    games=report["games"], eligible_games=report["eligible_games"], ineligible=report["ineligible"],
                    excluded_markets=report["excluded_markets"], qualifiers=report["qualifiers"], directions=directions)
        return verdicts

    def _agree(self, block, direction, got):
        """The fee scenario whose sums equal the evaluator's in every cell.

        make_pm always reads ``on``. make_k follows each game's dated evidence, so its
        totals may mix scenarios and then match neither.
        """
        def same(cell, scenario):
            where = tuple(int(x) * MS for x in cell["cell"].split("/"))
            games = self.slices[block, direction, scenario, where, cell["path"]].games.values()
            sums = total([g["event"] for g in games if g["event"]["eligible"]])
            return all(cell[k] == (None if v is None else str(v)) for k, v in (
                ("total", sums["net"]), *((k, sums[k]) for k in ("filled", "on_time", "held", "imputed"))))

        found = [s for s in SCENARIOS if all(same(cell, s) for cell in got["cells"])]
        require("on" in found or direction == "make_k", "totals differ from the evaluation")
        return found[0] if found else "mixed"

    # -- files ----------------------------------------------------------------------------
    def _write(self, name, kind, **body):
        self._raw(name, dict(version=VERSION, kind="maker_report_" + kind, **body))

    def _raw(self, name, value):
        payload = encoded(value) + b"\n"
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
        self.files[name] = dict(sha256=hashlib.sha256(payload).hexdigest(), byte_length=len(payload))


def _sync(directory):
    handle = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def _below(prints, linked):
    return bool(prints) and linked * THRESHOLDS.linkage_min[1] < prints * THRESHOLDS.linkage_min[0]


def _int(value):
    return None if value is None else int(value)


def _fraction(value):
    """An evaluator mean or bound: its exact fraction of 10^-18 dollars and a rounded decimal."""
    if value is None:
        return None
    return dict(exact=value, value=dec(round(Fraction(value))))


def _base(direction):
    return next(c for c in direction["cells"] if (c["cell"], c["path"]) == ("100/100", "N"))


def _order(e, start, event):
    """One maker order with everything that happened to it; times in seconds from the window start."""
    def at(t):
        return None if t is None else dec(t - start, 9)

    def price(p):
        return dec(p, 4)

    return dict(
        number=e["number"], family=e["family"], market=e["market"], hedge_market=e["hedge_market"], status=e["status"],
        bought=event.side(e["market"], e["book"]),
        opened=at(e["opened"]), closed=at(e["closed"]), took_s=None if e["closed"] is None else dec(
            e["closed"] - e["opened"], 9),
        price=price(e["fills"][0]["price"]), **{k: dec(v, 6) for k, v in e["size"].items()},
        late_paired=dec(e["size"]["paired"] - e["size"]["on_time"], 6),
        money={k: dec(v) for k, v in e["money"].items()}, result=dec(e["result"]), open_cost=dec(e["open_cost"]),
        fills=[dict(row=f["row"], at=at(f["at"]), price=price(f["price"]), qty=dec(f["qty"], 6), fee=dec(f["fee"]),
                    mode=f["mode"], flags=f["flags"], hedge_ask=price(f["hedge_ask"]), local_bid=price(f["local_bid"]),
                    quoted_hedge=price(f["quoted_hedge"]), rested_s=dec(f["rested"], 9), marks=_marks(f))
               for f in e["fills"]],
        attempts=[dict(row=a["row"], id=a["id"], stage=a["stage"], side=a["side"].lower(), market=a["market"],
                       of=event.side(a["market"], a["book"]),
                       qty=dec(a["qty"], 6), limit=price(a["limit"]), sent=at(a["sent"]), due=at(a["due"]),
                       hold_s=dec(a["hold"], 9), reason=a["reason"], lots=[lot for lot, _ in a["lots"]],
                       resolved=at(a["result"]["at"]), filled=dec(a["result"]["filled"], 6),
                       best=price(a["result"]["h1"]), outcome=a["result"]["reason"],
                       taken=[dict(price=price(p), qty=dec(q, 6), fee=dec(fee)) for p, q, fee in a["result"]["taken"]])
                  for a in e["attempts"]])


def _marks(fill):
    """The four displayed prices at each horizon, with the move against or for us on both venues."""
    rows, names = [], ("bid", "ask", "reason", "hedge_bid", "hedge_ask", "hedge_reason")
    for horizon, sides in sorted(moves(fill).items()):
        got = dict(zip(names, fill["marks"][horizon], strict=True))
        rows.append(dict(after_s=dec(horizon, 9),
                         **{k: v if k.endswith("reason") else dec(v, 4) for k, v in got.items()},
                         maker_move=dec(sides[0][0], 4), hedge_move=dec(sides[1][0], 4)))
    return rows


# -- gates --------------------------------------------------------------------------------
# How each evaluator rule reads: what its observation is and in which unit. A rule this
# table does not know stops the export, so a new gate can never go missing on the page.

GATES = {
    "hard_limits": "breaches", "paired_within_2s": "share", "unresolved_5s": "share", "unresolved_30s": "size",
    "known_exposure": "games", "complete_execution": "size", "complete_attribution": "games", "imputed_share": "share",
    "missed_share": "share", "active_games": "count", "filled_orders": "count", "filled_units": "size",
    "eligible_games": "count", "settlement_verified": "games", "maker_fee_evidence": "games", "clean_size": "share",
    "print_linkage": "share", "filled_in_linked_markets": "share", "neutral_total": "money",
    "neutral_interval": "money", "concentration": "concentration", "nonnegative_total": "money",
}
AT_LEAST = {"active_games", "filled_orders", "filled_units", "eligible_games"}
EFFECTS = ("breach", "evidence", "timing", "performance")


def _gate(rule):
    obj(rule, "rule effect passed observed threshold cell path")
    require(rule["rule"] in GATES and rule["effect"] in EFFECTS, "unknown gate: " + str(rule["rule"]))
    kind, seen, limit = GATES[rule["rule"]], rule["observed"], rule["threshold"]
    gate = dict(rule=rule["rule"], effect=rule["effect"], passed=rule["passed"], path=rule["path"],
                cell=rule["cell"] and rule["cell"].replace("/", "-"), unit=kind, part=None, whole=None, detail=None)
    if kind == "share":
        sign, _, bound = limit.partition(" ")
        part, whole = int(seen["part"]), int(seen["whole"])
        gate.update(unit="share", value=ratio(part, whole), part=str(part), whole=str(whole),
                    limit=dec(int(Fraction(bound) * 10**6), 6), comparison={">=": "at_least", "<=": "at_most"}[sign])
    elif kind == "games":
        gate.update(value=str(len(seen)), detail=seen, limit="0", comparison="at_most")
    elif kind == "breaches":
        gate.update(value=str(sum(int(v) for v in seen.values())), limit="0", comparison="at_most",
                    detail={k: int(v) for k, v in seen.items() if int(v)})
    elif kind == "concentration":
        top, whole = (None, None) if seen is None else (int(seen["max"]), int(seen["sum"]))
        gate.update(unit="share", value=ratio(top, whole) if whole and whole > 0 else None, part=dec(top),
                    whole=dec(whole), limit=dec(int(Fraction(*THRESHOLDS.concentration_max) * 10**6), 6),
                    comparison="at_most")
    elif kind == "money":
        gate.update(value=None if seen is None else dec(round(Fraction(seen))), limit="0",
                    comparison={"> 0": "above", ">= 0": "at_least"}[limit])
    else:
        scale = 18 if kind == "size" else 0
        gate.update(value=dec(int(seen), scale), limit=dec(int(limit), scale),
                    comparison="at_least" if rule["rule"] in AT_LEAST else "at_most")
    return gate


def _decisive(verdict, gates):
    """The rule groups behind the evaluator's verdict; first match wins (spec §6)."""
    failed = {g["effect"] for g in gates if not g["passed"]}
    if verdict == "go":
        require(not failed, "go with a failed gate")
        return []
    if verdict == "insufficient":
        require("evidence" in failed and "breach" not in failed, "insufficient without missing evidence")
        return ["evidence"]
    require(verdict == "no_go" and failed, "unknown verdict")
    return ["breach"] if "breach" in failed else [e for e in ("timing", "performance") if e in failed]


def verify(root):
    """Check every file of a finished report against its manifest; returns the file count."""
    root = Path(root)
    manifest = obj(decode((root / "manifest.json").read_bytes(), 64 * 1024 * 1024), "version kind files")
    require(type(manifest["version"]) is int and manifest["version"] == VERSION, "report version")
    require(manifest["kind"] == "maker_report_manifest", "report kind")
    present = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()} - {"manifest.json"}
    require(present == set(manifest["files"]), "report file set")
    for name, identity in manifest["files"].items():
        payload = (root / name).read_bytes()
        require(identity == dict(sha256=hashlib.sha256(payload).hexdigest(), byte_length=len(payload)),
                "report file identity: " + name)
        require(decode(payload, 64 * 1024 * 1024)["version"] == VERSION, "report file version: " + name)
    return len(present)

