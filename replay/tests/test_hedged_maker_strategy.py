"""Hedged maker §8 items 2-4 end to end: decoder, passive engine, policy, strict reader.

Books are written in whole contracts at integer price atoms, on one or more independent
games lines. Unless a test says otherwise the cell is 100/100 ms and PM holds are zero.
"""

from hashlib import sha256
import json
from pathlib import Path
from random import Random
import tempfile
import unittest
from unittest.mock import patch

from replay.economic_sdk.execution_terms import execution_delays
from replay.economic_sdk.passive.flow import MS, SECOND
from replay.economic_sdk.retention import required
from replay.economic_sdk.storage import stored_lines
from replay.preparation import digest
from replay.strategies import load_entrypoint
from replay.strategies.hedged_maker.contract import RUNS, Inputs, run_name
from replay.strategies.hedged_maker.output import ROWS, MakerWriter, read_manifest, read_result, reconciler
from replay.strategies.hedged_maker.strategy import Board, HedgedMaker, Marks, Outputs
from replay.streams.protocol import Decoder, ProtocolError, books_sha256, freeze
from replay.tests import test_bundle_coverage as coverage
from replay.tests.test_passive import END, Tape, native
from replay.tests.test_preparation import config as preparation_config, prepare
from replay.tests.test_streams import fields, records

CENT = 10**16
E18 = 10**18
FAMILY = {"moneyline_2way": "moneyline", "point_spread": "spread", "total_points": "total"}


def config(snapshot, fractional=()):
    source = [dict(url="https://example.invalid/fees", sha256="a" * 64, byte_length="0", retrieved_at="0")]
    bands = [["0", "10000", "100"]]
    return dict(version=1, snapshot_directory="test", snapshot_sha256=digest(snapshot), protocol_sha256="b" * 64,
                fees=dict(reference_ns="0", sources=dict(kalshi=source, polymarket=source)),
                orders=dict(source="assumed", bands=dict(kalshi=bands, polymarket=bands), market_bands={},
                            fractional_series=list(fractional)))


def snapshot(lines, initial, delay, depart):
    """Line i pays on bit i of the outcome, so lines never offset each other."""
    keys = [format(n, f"0{len(lines)}b") for n in range(2**len(lines))]
    plans, members, masks, markets, claims = [], [], [], [], []
    for i, kind in enumerate(lines):
        claims.append(dict(claim_id=f"c{i}", outcome_keys=[k for k in keys if k[i] == "1"]))
        for venue, books in (("kalshi", [(f"kalshi:K{i}", "outcome"), (f"kalshi:K{i}", "complement")]),
                             ("polymarket", [(f"polymarket:A{i}", "outcome"), (f"polymarket:B{i}", "outcome")])):
            name = f"{venue}:{'K' if venue == 'kalshi' else 'P'}{i}"
            plans += [dict(**native(b), venue=venue, lane=venue, price_scale="4",
                           quantity_scale="2" if venue == "kalshi" else "6") for b in books]
            members.append(dict(market_id=name, books=list(map(native, books))))
            masks += [dict(**native(b), market_id=name, claim_id=f"c{i}", negated=bool(n), space_shape_id="s",
                           status="MASKED", reason=None) for n, b in enumerate(books)]
            hold = None if venue == "kalshi" else delay
            markets.append(dict(market_id=name, market_type=kind, execution_terms=dict(
                changes=[{"from": "1970-01-01T00:00:00Z", "taker_delay_ms": hold}])))
    document = dict(version=2, event_id="game", participants=["a", "b"], markets=markets, claims=claims,
                    spaces=[dict(space_shape_id="s", scope="full_game", coverage="EXHAUSTIVE", best_of=None,
                                 outcome_keys=keys)])
    scopes = [dict(start_ns="0", end_ns=str(END), members=members, outcome_books=masks)]
    if depart:
        at, venue = depart
        scopes[0]["end_ns"] = str(at)
        scopes.append(dict(start_ns=str(at), end_ns=str(END),
                           members=[m for m in members if not m["market_id"].startswith(venue)],
                           outcome_books=[m for m in masks if not m["market_id"].startswith(venue)]))
    settings = dict(start_ns="0", end_ns=str(END), pins=initial["pins"], lower_bound="clip", bundle_id="bundle")
    return dict(version=3, config=settings, plans=plans, scopes=scopes,
                outcomes=dict(provider="universe", document=document))


class Side(Tape):
    """One venue's market of one line, with the passive tests' book helpers."""

    def __init__(self, game, venue, i):
        self.game, self.pm, self.venue = game, venue == "polymarket", venue
        self.books = (((f"polymarket:A{i}", "outcome"), (f"polymarket:B{i}", "outcome")) if self.pm
                      else ((f"kalshi:K{i}", "outcome"), (f"kalshi:K{i}", "complement")))
        self.scale, self.one = ("6", 10**6) if self.pm else ("2", 100)
        self.decoder = game.decoder

    @property
    def risk(self):
        return self.game.risk

    def cut(self, *args, **kwargs):
        self.game.cut(*args, **kwargs)

    def book(self, t, bids, asks):
        """Replace both ladders of the first book: {price: contracts}."""
        self.anchor(t, *({p: int(q * self.one) for p, q in x.items()} for x in (bids, asks)))

    def set(self, t, price, size, *, ask=False):
        self.level(t, int(size * self.one), price, ask=ask, clock=t)

    def sell(self, t, size, price, left):
        """A print into the bid at ``price`` that leaves ``left`` contracts there."""
        self.hit(t, int(size * self.one), int(left * self.one), price)


class Memory:
    """A writer that keeps rows."""

    def __init__(self):
        self.rows = []

    def row(self, t_ns, scope, path, mode, kind, body):
        self.rows.append((t_ns, scope, path, mode, kind, json.loads(json.dumps(body))))
        return len(self.rows) - 1

    def finish(self):
        return self.rows


class Game:
    """A two-venue tape into one direction, scenario and cell, or into chosen paths."""

    def __init__(self, case, run=None, *, lines=("moneyline_2way",), delay=0, fractional=(), select=None,
                 depart=None, sparse=False):
        self.case, self.sparse = case, sparse
        self.template = records()[0]
        initial = self.template["body"]
        self.snapshot = snap = snapshot(lines, initial, delay, depart)
        initial.update(**{k: v for k, v in snap["config"].items() if k != "bundle_id"}, plans=snap["plans"],
                       **required(snap))
        self.decoder = Decoder("contract", "golden", initial, int(initial["max_entry_bytes"]),
                               sections=frozenset(("record", "events")))
        self.config, self.select = config(snap, fractional), select
        with patch("replay.strategy_sdk.load_snapshot", return_value=freeze(snap)):
            if run:
                self.root = case.directory()
                self.key, self.inputs = run, Inputs(self.config)
                self.outputs = Outputs(self.writer)
                self.board = Board(self.inputs, self.outputs, select=[f"{run_name(*run)}/{p}" for p in "PNO"])
                self.strategy = self.board.engine
            elif select:
                self.inputs, self.outputs = Inputs(self.config), Outputs(lambda *_: Memory())
                self.board = Board(self.inputs, self.outputs, select=select)
                self.strategy = self.board.engine
            else:
                self.root = case.directory()
                self.strategy = HedgedMaker(dict(config=self.config, output_directory=str(self.root), run_id="run",
                                                 attempt_id="a" * 32, group="maker", identity="c" * 64))
                self.board = self.strategy.board
        self.seq = self.risk = 0
        self.send("initial", initial)
        self.pin = initial["pins"][0]
        self.cut(0, window=True)
        self.k = [Side(self, "kalshi", i) for i in range(len(lines))]
        self.p = [Side(self, "polymarket", i) for i in range(len(lines))]

    def writer(self, direction, scenario, cell):
        (self.root / "out").mkdir()
        return MakerWriter(self.root / "out", protocol_sha256="b" * 64, event_id="game", shape_id="s",
                           direction=direction, scenario=scenario, maker_ns=cell[0], hedge_ns=cell[1])

    def send(self, kind, body):
        self.strategy(self.decoder.apply(fields({**self.template, "sequence": str(self.seq), "kind": kind,
                                                 "body": body})))
        self.seq += 1

    cut = Tape.cut

    def quiet(self, *times):
        """Cuts that change nothing but keep both venues fresh, or nothing at all when sparse."""
        for t in times:
            self.k[0].set(t, 100, 50 + t // MS % 7)
            self.p[0].set(t, 100, 50 + t // MS % 7)

    def look(self, t):
        """An empty cut: everything the policies owe before ``t`` is now done."""
        self.cut(t)
        return self.policy()

    def policy(self, name="N"):
        return next(p for p in self.board.policies if p.name == name)

    def terminal(self):
        self.send("terminal", dict(cuts=str(self.seq - 1), risk_cuts=str(self.risk),
                                   books_sha256=books_sha256(self.decoder.books)))

    def finish(self):
        """Close the run, then read it back through the strict reader and the money check."""
        self.terminal()
        self.board.finish()
        output = self.outputs.files[self.key]
        rows, write = [], output.writer.row

        def keep(*row):
            rows.append(row)
            return write(*row)
        output.writer.row = keep
        output.finish(END, self.board.engine.scope, self.inputs.coverage(self.board.engine), self.board.eligible, "s")
        self.result = read_result(self.root / "out", reconcile=reconciler(self.snapshot))
        self.case.assertTrue(self.result.reconciled)
        return self.result.summaries["N", "policy", "event"]


class Case(unittest.TestCase):
    def directory(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        return Path(scratch.name).resolve()


    def check(self, summary, **expected):
        """Sizes in contracts, money in cents; both exact."""
        for name, value in expected.items():
            if type(value) is not bool:
                scale = CENT if name in MONEY else 1 if name in COUNT else E18
                value = round(value * scale)
            self.assertEqual(summary[name], value, name)


MONEY = ("spread adverse slippage unattributed residual_floor maker_fees hedge_fees exit_fees conditional net "
         "peak_loss").split()
COUNT = "orders filled_orders restarts excluded_ns".split()


def base(direction="make_pm", scenario="on", cell=(100, 100)):
    return direction, scenario, (cell[0] * MS, cell[1] * MS)


def record(game):
    """Every row the policy hands to its output, as (seconds, path, kind, body)."""
    rows, output = [], game.outputs.files[game.key]
    add = output.add

    def keep(policy, kind, body, lot=None):
        rows.append((game.board.engine.now / SECOND, policy.name, kind, dict(body)))
        add(policy, kind, body, lot)
    output.add = keep
    return rows


def stages(rows, path="N"):
    """[(sent, stage, side book instrument, qty atoms, limit, reason, landed, filled, reason)]."""
    sent, out = {}, []
    for t, name, kind, body in rows:
        if name == path and kind == "attempt":
            sent[body["id"]] = t, body
        elif name == path and kind == "result":
            at, a = sent[body["id"]]
            out.append((at, a["stage"], a["book"][0].split(":")[0], a["qty"], a["limit"], t, body["filled"],
                        body["reason"]))
    return out


class HandCases(Case):
    """make_pm: PM A bid .40 over .39, asks .42; Kalshi YES bid .45 makes NO cost .55."""

    def game(self, cell=(100, 100), kalshi=None, **options):
        g = Game(self, base(cell=cell), **options)
        g.log = record(g)
        for k, p in zip(g.k, g.p):
            k.book(MS, kalshi or {4500: 10, 100: 50}, {6500: 100})
            p.book(MS, {4000: 100, 3900: 100, 3000: 100, 100: 50}, {4200: 100})
        return g

    def test_step_2_quotes_one_side_and_the_thin_best_does_not_clear(self):
        g = self.game()
        policy = g.look(2 * MS)
        rest, = policy.orders.values()
        self.assertEqual((rest.line.route.book[0], rest.quote.price, rest.quote.last, rest.quote.cap),
                         ("polymarket:A0", 4000, 5500, 5700))
        self.assertEqual(rest.quote.margin, 22 * CENT)  # .50 gross, .18 fee, .10 hurdle
        # The hedge thins to one at .55 and nine at .60: .50 total cost over, cancel at once.
        g.k[0].set(SECOND, 4000, 9)
        g.k[0].set(SECOND + MS, 4500, 1)
        g.look(SECOND + 2 * MS)
        self.assertEqual((rest.reason, rest.cancel_due), ("depth", SECOND + 101 * MS))
        self.assertEqual(policy.risk.event_qty, 10 * 10**6)  # The request frees nothing.
        g.quiet(2 * SECOND)
        self.assertEqual((policy.orders, policy.risk.event_qty), ({}, 0))
        self.check(g.finish(), orders=1, filled=0, net=0)

    def test_step_3_primary_across_two_levels(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].book(SECOND + 50 * MS, {4400: 6, 4300: 4, 100: 50}, {6500: 100})
        g.quiet(3 * SECOND)
        s = g.finish()
        self.assertEqual(stages(g.log), [(1.0, "primary", "kalshi", 1000, 5700, 1.1, 1000, "ok")])
        self.check(s, filled=10, paired=10, on_time=10, spread=50, adverse=-10, slippage=-4, hedge_fees=18, net=18)
        unhedged = g.result.summaries["N", "unhedged", "event"]
        self.check(unhedged, filled=10, held=10, residual_floor=-400, net=-400)

    def test_step_3_retry_buys_the_last_four_at_59(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].book(SECOND + 50 * MS, {4400: 6, 4100: 4, 100: 50}, {6500: 100})
        g.quiet(3 * SECOND)
        s = g.finish()
        self.assertEqual(stages(g.log), [(1.0, "primary", "kalshi", 1000, 5700, 1.1, 600, "partial"),
                                         (1.2, "retry", "kalshi", 400, 5900, 1.3, 400, "ok")])
        self.check(s, paired=10, on_time=10, spread=50, adverse=-22, slippage=0, hedge_fees=18, net=10)

    def test_final_sells_locally_within_five_cents(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].book(SECOND + 50 * MS, {3000: 100, 100: 50}, {6500: 100})
        g.quiet(3 * SECOND)
        s = g.finish()
        self.assertEqual([row[1:5] + row[6:] for row in stages(g.log)],
                         [("primary", "kalshi", 1000, 5700, 0, "miss"), ("retry", "kalshi", 1000, 5900, 0, "miss"),
                          ("final", "polymarket", 10**7, 3500, 10**7, "ok")])
        # Sold at the .40 it was bought for; taker .05 x 10 x .4 x .6.
        self.check(s, exited=10, paired=0, exit_fees=12, net=-12)
        self.assertEqual(g.policy().risk.stopped, None)

    def test_a_profitable_exit_takes_capital_in_use_below_zero(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].book(SECOND + 50 * MS, {3000: 100, 100: 50}, {6500: 100})  # Both hedges miss.
        g.p[0].book(SECOND + 60 * MS, {4400: 100, 100: 50}, {4600: 100})
        g.quiet(3 * SECOND)
        s = g.finish()  # The strict reader takes the output back.
        # Bought at .40 and sold at .44; taker .05 x 10 x .44 x .56.
        self.check(s, exited=10, exit_fees=12.32, net=27.68)
        rows = [row for row in g.result.capital() if row[1:3] == ("N", "polymarket")]
        # Nothing else is open, and the credited sale brought in more than the purchase took.
        self.assertEqual(min(end for *_, end in rows), round(-27.68 * CENT))
        self.assertEqual(s["peak_capital"][1], max(high for *_, high, _ in rows))

    def test_flatten_repeats_each_second_after_the_hard_age(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].book(SECOND + 50 * MS, {2900: 100, 100: 50}, {6500: 100})
        g.p[0].book(SECOND + 60 * MS, {3000: 50, 100: 50}, {4200: 100})
        g.quiet(3 * SECOND, 5 * SECOND)
        g.p[0].set(6 * SECOND + 40 * MS, 100, 0)
        g.p[0].set(6 * SECOND + 50 * MS, 3000, 4)  # Only four are bid when the first flatten lands.
        g.p[0].set(6 * SECOND + 500 * MS, 3000, 50)
        g.quiet(8 * SECOND)
        s = g.finish()
        self.assertEqual([row[:2] + row[5:] for row in stages(g.log)][2:],
                         [(1.3, "final", 1.4, 0, "miss"), (6.0, "flatten", 6.1, 4 * 10**6, "partial"),
                          (7.0, "flatten", 7.1, 6 * 10**6, "ok")])
        stop, = [body for _, path, kind, body in g.log if (path, kind) == ("N", "stop")]
        self.assertEqual((stop["reason"], stop["observed"]), ("deadline", 5 * SECOND))
        # Local .70 + .0105 beats the .71 NO ask. Ten sold at .30 after paying .40.
        self.check(s, exited=10, late5=10, raw5=10, late30=0, exit_fees=10.5, net=-110.5)
        self.assertEqual(s["orders"], 1)  # Nothing is posted after the stop.

    def test_blocked_sale_falls_back_to_the_complement(self):
        g = self.game()
        g.p[0].sell(SECOND, 4, 3900, 96)  # Four is below the PM sale minimum.
        g.k[0].book(SECOND + 50 * MS, {3800: 100, 100: 50}, {6500: 100})
        g.quiet(3 * SECOND)
        s = g.finish()
        self.assertEqual([row[1:5] + row[6:] for row in stages(g.log)][2:],
                         [("final", "kalshi", 400, 6500, 400, "ok")])
        # 4(1-.40-.55) = .20, then .55 to .62; fee .07 x 4 x .62 x .38 rounds up to .07.
        self.check(s, paired=4, spread=20, adverse=-28, hedge_fees=7, net=-15)
        self.assertEqual((s["on_time"], s["held"]), (0, 0))

    def test_two_pending_tens_fill_the_market_and_a_request_frees_nothing(self):
        lines = ("moneyline_2way", "point_spread", "total_points")
        g = Game(self, base(), lines=lines)
        for k, p in zip(g.k, g.p):
            k.book(MS, {4500: 100, 100: 50}, {5500: 100})
            p.book(MS, {4000: 100, 100: 50}, {6000: 100})
        policy = g.look(2 * MS)
        self.assertEqual({m: q for m, q in policy.risk.market_qty.items()},
                         {"polymarket:P0": 20 * 10**6, "polymarket:P1": 20 * 10**6})
        self.assertEqual(policy.risk.blocks["total"]["quantity"], 2)
        for side in g.p:  # Outbid by a cent; the rejoin waits until 500 ms of rest and the cancel.
            side.set(300 * MS, 4100, 100)
        g.quiet(650 * MS)
        reasons = [r.reason for r in policy.orders.values()]
        self.assertEqual((reasons.count("ok"), len(reasons), policy.risk.event_qty), (2, 4, 40 * 10**6))
        self.assertEqual(policy.risk.blocks["total"]["quantity"], 4)
        g.quiet(800 * MS)
        self.assertEqual(sorted(r.quote.price for r in policy.orders.values()), [4000, 4000, 4100, 4100])
        self.assertEqual(policy.risk.event_qty, 40 * 10**6)
        g.finish()

    def test_a_cancel_in_flight_can_still_fill(self):
        g = self.game(cell=(250, 100))
        g.k[0].book(SECOND, {4000: 100, 100: 50}, {6500: 100})  # NO now .60: coverage fails.
        rest, = g.look(SECOND + MS).orders.values()
        self.assertEqual(rest.cancel_due, SECOND + 250 * MS)
        g.k[0].book(SECOND + 50 * MS, {4400: 100, 100: 50}, {6500: 100})
        g.p[0].sell(SECOND + 100 * MS, 6, 3900, 94)
        g.quiet(3 * SECOND)
        s = g.finish()
        self.assertEqual(stages(g.log), [(1.1, "primary", "kalshi", 600, 5700, 1.2, 600, "ok")])
        self.check(s, filled=6, paired=6, spread=24, adverse=0)

    def test_first_fill_pauses_until_both_sides_end_and_the_hedge_lands(self):
        g = Game(self, base(cell=(250, 100)))
        g.k[0].book(MS, {4500: 100, 100: 50}, {5500: 100})
        g.p[0].book(MS, {4000: 100, 3900: 100, 100: 50}, {6000: 100})
        policy = g.policy()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.look(SECOND + MS)
        other, = policy.orders.values()
        self.assertEqual((other.line.route.book[0], other.reason, other.cancel_due),
                         ("polymarket:B0", "partial", SECOND + 250 * MS))
        g.quiet(SECOND + 150 * MS)  # Hedged, but the other side is still pending.
        self.assertEqual((policy.exposures, len(policy.orders)), ({}, 1))
        g.quiet(SECOND + 300 * MS)
        self.assertEqual({r.id > other.id for r in policy.orders.values()}, {True})
        self.assertEqual(len(policy.orders), 2)
        self.check(g.finish(), orders=4, filled=10, paired=10, on_time=10)

    def test_a_fresh_loss_pauses_and_the_same_loss_locked_stops(self):
        lines = ("moneyline_2way", "point_spread")
        g = self.game(lines=lines, kalshi={1000: 100, 100: 50})
        for p in g.p:
            p.book(2 * MS, {8000: 100, 7900: 100, 100: 50}, {8200: 100})
        for k in g.k:
            k.book(3 * MS, {8800: 100, 100: 50}, {9000: 100})
        policy = g.look(500 * MS)
        g.p[0].sell(SECOND, 10, 7900, 90)
        g.look(SECOND + MS // 2)
        self.assertEqual((policy.risk.halted(), len(policy.orders)), (None, 1))
        g.k[0].book(SECOND + MS, {100: 50}, {9000: 100})  # The hedge disappears.
        g.p[1].sell(SECOND + 2 * MS, 10, 7900, 90)
        g.look(SECOND + 3 * MS)
        self.assertEqual((policy.risk.stopped, policy.risk.halted()), (None, "loss"))  # 16 fresh
        g.quiet(1150 * MS)  # The second line hedges at .12: only 8 is still open.
        self.assertEqual((policy.risk.halted(), policy.risk.stopped), (None, None))
        g.p[0].book(1200 * MS, {100: 50}, {8200: 100})
        g.quiet(3 * SECOND, 5 * SECOND, 5900 * MS)
        g.quiet(6001 * MS)
        self.assertEqual(policy.risk.stopped, "deadline")
        g.finish()

    def test_short_break_defers_the_ioc_and_restarts_only_the_hard_clock(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].gap(SECOND + 50 * MS)
        for t in (2, 3):
            g.p[0].set(t * SECOND, 100, 40 + t)
        self.assertEqual(len(g.policy().flights), 1)
        g.k[0].book(4 * SECOND, {4400: 6, 3800: 100, 100: 50}, {6500: 100})
        g.p[0].set(6500 * MS, 100, 30)
        s = g.finish()
        # Recovered prices, original .57 limit; past two seconds the retry has no time left.
        self.assertEqual(stages(g.log)[0], (1.0, "primary", "kalshi", 1000, 5700, 4.0, 600, "partial"))
        self.assertEqual([row[:2] + row[6:] for row in stages(g.log)][1:],
                         [(4.1, "retry", 0, "deadline"), (4.1, "final", 400, "ok")])
        self.check(s, paired=10, on_time=0, late5=0, raw5=0, restarts=1, excluded_ns=3 * SECOND, incomplete=False)
        self.assertIsNone(g.policy().risk.stopped)

    def test_a_break_over_ten_seconds_leaves_the_ioc_unknown(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].gap(SECOND + 50 * MS)
        for t in range(2, 14):
            g.p[0].set(t * SECOND, 100, 40 + t)
        g.k[0].book(14 * SECOND, {4400: 100, 100: 50}, {6500: 100})
        s = g.finish()
        self.assertEqual(stages(g.log), [(1.0, "primary", "kalshi", 1000, 5700, 11.050000001, None, "unknown")])
        self.check(s, pending=10, incomplete=True)
        self.assertIsNone(s["net"])
        self.assertEqual(g.policy().risk.stopped, "deadline")

    def test_a_broken_hedge_venue_does_not_stop_a_local_exit(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].set(SECOND + 50 * MS, 4500, 0)  # Primary misses, then the venue drops.
        g.k[0].gap(SECOND + 150 * MS)
        g.p[0].set(2 * SECOND, 100, 40)
        self.assertEqual(g.policy().exposures, {})
        self.assertEqual([row[:4] + row[5:] for row in stages(g.log)][1:],
                         [(1.2, "retry", "kalshi", 1000, 1.2, 0, "book"),
                          (1.2, "final", "polymarket", 10**7, 1.3, 10**7, "ok")])
        self.check(g.finish(), exited=10, incomplete=False, net=-12)

    def test_an_imputed_fill_is_hedged_from_recovery(self):
        g = self.game()
        g.p[0].gap(SECOND)
        g.k[0].set(SECOND + MS, 100, 49)
        g.p[0].book(2 * SECOND, {3900: 100, 100: 50}, {4200: 100})
        g.quiet(3 * SECOND)
        s = g.finish()
        fill, = [(t, body) for t, path, kind, body in g.log if (path, kind) == ("N", "fill")]
        self.assertEqual((fill[0], fill[1]["mode"], fill[1]["qty"], fill[1]["trade"]), (2.0, "imputed", 10**7, None))
        self.assertEqual(stages(g.log), [(2.0, "primary", "kalshi", 1000, 5700, 2.1, 1000, "ok")])
        self.check(s, imputed=10, paired=10, on_time=10, incomplete=False, without_imputed=0)

    def test_quiet_tail_expires_freshness_and_cancels(self):
        g = self.game()
        policy = g.look(2 * MS)
        g.p[0].set(3 * SECOND, 100, 49)  # Kalshi was last heard at 1 ms.
        rest, = policy.orders.values()
        g.cut(6 * SECOND)
        self.assertEqual((rest.reason, rest.cancel_due), ("stale", 5101 * MS + 1))
        self.assertEqual(policy.orders, {})
        g.quiet(7 * SECOND)  # Both venues speak again: visit everything once.
        g.look(7 * SECOND + MS)
        self.assertEqual(len(policy.orders), 1)
        g.finish()

    def test_wind_down_leaves_nothing_open(self):
        g = self.game()
        policy = g.policy()
        for t in range(1, 40):
            g.quiet(t * SECOND)
            self.assertEqual(len(policy.orders), int(t < 35))
        s = g.finish()
        self.check(s, orders=1, incomplete=False, net=0)

    def test_departed_hedge_cancels_and_an_unknown_taker_hold_blocks(self):
        g = self.game(depart=(3 * SECOND, "kalshi"))
        rest, = g.look(2 * MS).orders.values()
        g.p[0].set(3500 * MS, 100, 49)
        self.assertEqual((rest.reason, rest.cancel_due), ("route", 3100 * MS))
        self.check(g.finish(), orders=1, incomplete=False)
        g = Game(self, base("make_k"), delay=None)
        g.k[0].book(MS, {4000: 100, 100: 50}, {5000: 100})
        g.p[0].book(MS, {4500: 100, 100: 50}, {5200: 100})
        self.assertEqual(g.look(2 * MS).risk.blocks["moneyline"]["delay"], 1)
        self.check(g.finish(), orders=0)

    def test_spent_depth_reopens_only_with_new_size(self):
        g = self.game(kalshi={4400: 100, 100: 50})
        policy, k = g.policy(), g.k[0]
        g.k[0].book(500 * MS, {4500: 6, 4400: 4, 100: 50}, {6500: 100})
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.p[0].set(1100 * MS, 100, 49)
        g.look(1101 * MS)
        left = lambda: policy.view(g.board.engine.markets["kalshi:K0"])[1][1][0]  # noqa: E731
        self.assertEqual(left(), ((9900, 10 * 10**6),))  # Both levels are ours.
        self.assertEqual(policy.orders, {})
        for size, free in ((6, 0), (8, 2), (7, 1)):
            k.set(1200 * MS + size * MS if size != 7 else 1300 * MS, 4500, size)
            levels = dict(left())
            self.assertEqual(levels.get(5500, 0), free * 10**6)
        self.check(g.finish(), paired=10)


class GatherCases(Case):
    """make_k: buy Kalshi YES at .40, hedge PM B at .55 (A bid .45). PM needs five."""

    def game(self, cell=(100, 100), **options):
        g = Game(self, base("make_k", cell=cell), **options)
        g.log = record(g)
        g.k[0].book(MS, {4000: 100, 3900: 100, 100: 50}, {5000: 100})
        g.p[0].book(MS, {4500: 100, 100: 50}, {5200: 100})
        return g

    def test_two_then_three_a_second_later_hedge_five(self):
        g = self.game()
        policy = g.policy()
        g.k[0].sell(SECOND, 2, 3900, 98)
        g.quiet(1500 * MS)
        rest, = policy.orders.values()
        self.assertEqual((rest.reason, rest.left, policy.flights), (None, 8 * 10**6, {}))
        g.k[0].sell(2 * SECOND, 3, 3900, 95)
        g.look(2 * SECOND + MS)
        self.assertEqual(rest.cancel_due, 2100 * MS)
        g.quiet(4 * SECOND)
        s = g.finish()
        self.assertEqual(stages(g.log), [(2.0, "primary", "polymarket", 5 * 10**6, 5700, 2.1, 5 * 10**6, "ok")])
        # The first two took 1.1 s, both within two seconds of their own fill.
        self.check(s, filled=5, paired=5, on_time=5, spread=25, adverse=0, slippage=0)

    def test_two_alone_go_straight_to_final_at_two_seconds(self):
        g = self.game()
        g.k[0].sell(SECOND, 2, 3900, 98)
        g.quiet(2500 * MS, 4 * SECOND)
        s = g.finish()
        # Our cancel lands with the sale, so nothing of ours is in its way.
        self.assertEqual(stages(g.log), [(3.0, "final", "kalshi", 200, 3500, 3.1, 200, "ok")])
        self.check(s, exited=2, paired=0, held=0)
        self.assertIsNone(g.policy().risk.stopped)

    def test_final_sale_waits_for_our_own_slower_cancel(self):
        g = self.game(cell=(250, 100))
        g.k[0].sell(SECOND, 2, 3900, 98)
        g.quiet(2500 * MS, 4 * SECOND)
        s = g.finish()
        self.assertEqual(stages(g.log), [(3.25, "final", "kalshi", 200, 3500, 3.35, 200, "ok")])
        self.check(s, exited=2)

    def test_gathering_stops_when_the_remainder_is_no_longer_covered(self):
        g = self.game()
        g.k[0].sell(SECOND, 2, 3900, 98)
        g.p[0].book(1200 * MS, {4000: 100, 100: 50}, {5200: 100})
        rest, = g.look(1201 * MS).orders.values()
        self.assertEqual((rest.reason, rest.cancel_due), ("depth", 1300 * MS))
        g.quiet(2500 * MS, 4 * SECOND)
        self.check(g.finish(), exited=2)

    def test_fractional_series_trade_hundredths(self):
        for fractional, exited in ((("K0",), 2.5), ((), 2)):
            g = self.game(fractional=fractional)
            g.k[0].sell(SECOND, 2.5, 3900, 97.5)
            for t in range(2, 9):
                g.quiet(t * SECOND)
            s = g.finish()
            self.check(s, exited=exited, held=2.5 - exited)
            self.assertEqual(g.policy().risk.stopped, None if exited == 2.5 else "deadline")
            self.assertEqual(s["blocks"].get("minimum", 0) > 0, exited == 2)


class ObservationCases(Case):
    """§7 fill context, marks, order endings and refusals by side, on HandCases' books."""

    game = HandCases.game

    def rows(self, game, kind, path="N"):
        """[(ns, body)] of one path, read back from the published file."""
        root, rows = game.root / "out", []
        for payload in stored_lines(root, ROWS, read_manifest(root)["stream"], 64 * 1024):
            row = json.loads(payload)
            if (row["kind"], row["path"]) == (kind, path):
                rows.append((int(row["t_ns"]), row["body"]))
        return rows

    def quoting(self, game):
        return next(body for _, body in self.rows(game, "quoting") if body["family"] == "moneyline")

    def test_a_fill_keeps_its_quote_its_wait_and_displayed_prices_later(self):
        g = self.game()
        g.k[0].book(500 * MS, {4400: 10, 100: 50}, {6500: 100})  # The hedge moves a cent while we wait.
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.p[0].set(2 * SECOND, 4100, 30)  # Exactly one second later counts,
        policy = g.look(2 * SECOND + 1)
        g.p[0].set(2 * SECOND + 1, 4100, 0)  # one nanosecond more does not.
        self.assertEqual(policy.view(g.board.engine.markets["kalshi:K0"])[1][1][0][0][0], 9900)  # We took all at .56.
        g.p[0].set(5500 * MS, 100, 49)  # Kalshi has been silent since .5 s.
        g.quiet(30 * SECOND)
        g.p[0].gap(30500 * MS)
        g.k[0].set(30900 * MS, 100, 40)
        g.k[0].set(32 * SECOND, 100, 41)
        self.check(g.finish(), filled=10, paired=10, spread=40)
        (t, fill), = self.rows(g, "fill")
        self.assertEqual((t, fill["rested_ns"]), (SECOND, str(899 * MS)))
        self.assertEqual([fill[k] for k in ("price", "hedge_best", "hedge_last", "h0", "bid0")],
                         ["4000", "5500", "5500", "5600", "4000"])
        self.assertEqual([(t, *(b[k] for k in "horizon_ns bid ask reason hedge_bid hedge_ask hedge_reason".split()))
                          for t, b in self.rows(g, "mark")], [
            (2 * SECOND, str(SECOND), "4100", "4200", "ok", "3500", "5600", "ok"),
            (6 * SECOND, str(5 * SECOND), "4000", "4200", "ok", None, None, "stale"),
            (31 * SECOND, str(30 * SECOND), None, None, "book", "3500", "5600", "ok")])

    def test_marks_after_a_departure_and_after_the_end(self):
        g = self.game(depart=(3 * SECOND, "kalshi"))
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.p[0].set(5 * SECOND, 100, 49)
        g.p[0].set(30 * SECOND, 100, 48)
        g.finish()
        self.assertEqual([(b["reason"], b["hedge_reason"], b["hedge_ask"]) for _, b in self.rows(g, "mark")],
                         [("ok", "ok", "5500"), ("ok", "route", None), ("ok", "route", None)])
        g = self.game()
        g.quiet(*range(4 * SECOND, 16 * SECOND, 4 * SECOND))
        g.p[0].sell(15 * SECOND, 10, 3900, 90)
        g.quiet(16 * SECOND, 20 * SECOND)
        g.finish()
        self.assertEqual([(t, b["horizon_ns"], b["reason"], b["hedge_reason"]) for t, b in self.rows(g, "mark")][-1],
                         (END, str(30 * SECOND), "end", "end"))

    def test_every_order_says_how_it_ended(self):
        def run(change, **options):
            g = self.game(**options)
            change(g)
            g.finish()
            row = self.quoting(g)
            return {k: row[k] for k in ("cancelled", "rejected", "censored") if row[k]}, row

        ends, row = run(lambda g: (g.k[0].set(SECOND, 4500, 1), g.k[0].set(2 * SECOND, 100, 49)))
        self.assertEqual((ends, row["rested"], row["rested_ns"], row["filled"]),
                         ({"cancelled": {"depth": "1"}}, "1", str(SECOND - MS), "0"))
        ends, row = run(lambda g: (g.p[0].set(50 * MS, 4000, 0), g.p[0].set(51 * MS, 4000, 100, ask=True)))
        self.assertEqual((ends["rejected"], row["quote_blocks"]["miss"], row["hedge_blocks"]), ({"miss": "1"}, "1", {}))
        ends, _ = run(lambda g: g.p[0].set(3500 * MS, 100, 49), depart=(3 * SECOND, "polymarket"))
        self.assertEqual(ends, {"censored": {"route": "1"}})

        def broken(g):
            g.p[0].gap(SECOND)
            g.p[0].book(2 * SECOND, {4000: 100, 100: 50}, {4200: 100})
        self.assertEqual(run(broken)[0]["cancelled"]["recovery"], "1")

        def filled(g):
            g.p[0].sell(SECOND, 10, 3900, 90)
            g.quiet(3 * SECOND)
        _, row = run(filled)
        self.assertEqual(row["filled"], "1")

    def test_refusals_are_told_apart_by_side(self):
        g = self.game()
        g.p[0].sell(SECOND, 10, 3900, 90)
        g.k[0].set(SECOND + 50 * MS, 4500, 0)
        g.k[0].gap(SECOND + 150 * MS)  # The retry finds no book and the exit goes home instead.
        g.p[0].set(2 * SECOND, 100, 40)
        s = g.finish()
        row = self.quoting(g)
        self.assertEqual(row["hedge_blocks"], {"book": "1"})
        self.assertGreater(int(row["quote_blocks"]["book"]), 0)
        self.assertEqual(s["blocks"]["book"], int(row["quote_blocks"]["book"]) + 1)

    def test_recording_marks_changes_nothing_else(self):
        everything = [f"{run_name(*r)}/{p}" for r in RUNS for p in "PNO"]

        def run(seed):
            g = Game(self, lines=("moneyline_2way", "total_points"), select=everything)
            wander(g, seed)
            g.terminal()
            g.board.finish()
            result, marks = {}, 0
            for policy in g.board.policies:
                policy.output.flush()
                rows = [r for r in policy.output.writer.rows if r[2] == policy.name]
                marks += sum(r[4] == "mark" for r in rows)
                for row in rows:
                    for name in ("lots", "lot"):  # Row numbers move with the marks; the lots keep their order.
                        row[5].pop(name, None)
                result[policy.label] = ([r for r in rows if r[4] != "mark"], policy.ledger.close(policy.risk),
                                        policy.risk.blocks, policy.path.last_id)
            return result, marks
        for seed in range(3):
            with_marks, count = run(seed)
            with patch.object(Marks, "watch", lambda *_: None):
                without, none = run(seed)
            self.assertEqual(with_marks, without)
            self.assertGreater(count, none)


def wander(game, seed, steps=220):
    """Random quotes, prints and breaks on both venues of every line."""
    rng, books = Random(seed), {}
    for i, (k, p) in enumerate(zip(game.k, game.p)):
        books[k] = {4500: 40, 4400: 60, 4300: 90, 100: 50}, {6000: 40, 6200: 80}
        books[p] = {4000: 40, 3900: 60, 3700: 90, 100: 50}, {4300: 40, 4400: 80}
    normal = {side: tuple(map(dict, levels)) for side, levels in books.items()}
    for side, levels in books.items():
        side.book(MS, *levels)
    other = {**dict(zip(game.k, game.p)), **dict(zip(game.p, game.k))}
    pulled, t = [], 100 * MS

    def replace(side, bids, asks):
        books[side] = dict(bids), dict(asks)
        side.book(t, *books[side])
    for _ in range(steps):
        t += rng.choice((MS, 30 * MS, 120 * MS, 300 * MS))
        if t > END - 5 * SECOND:
            break
        if pulled and rng.random() < .1:
            side = pulled.pop(0)
            replace(side, *normal[side])
            t += MS
        side = rng.choice(list(books))
        bids, asks = books[side]
        roll = rng.random()
        if roll < .03:
            side.gap(t)
            t += rng.choice((200 * MS, SECOND, 3 * SECOND))
            if rng.random() < .5:
                bids.pop(max(bids), None) if len(bids) > 2 else None
            side.book(t, bids, asks)
        elif roll < .45:
            price = max(bids)
            size = min(bids[price] - 1, rng.choice((1, 3, 7, 20)))
            if size > 0:
                bids[price] -= size
                side.sell(t, size, price, bids[price])
                for quote, chance in ((other[side], .5), (side, .3)):  # Depth leaves both ends at times.
                    if quote not in pulled and rng.random() < chance:
                        t += 30 * MS
                        pulled.append(quote)
                        replace(quote, {100: 50}, {9900: 50})
        elif roll < .7:
            price = rng.choice([p for p in bids if p > 100] or [100])
            bids[price] = rng.randint(1, 90)
            side.set(t, price, bids[price])
        elif roll < .85:
            top = max(bids)
            price = top + rng.choice((-200, -100, 100))
            if 100 <= price < min(asks) - 100:
                bids[price] = rng.randint(1, 60)
                side.set(t, price, bids[price])
        else:
            price = min(asks)
            asks[price] = rng.randint(1, 90)
            side.set(t, price, asks[price], ask=True)
        game.cut(t + 500_000, omit=game.sparse)
    return t


LINES = ("moneyline_2way", "total_points")


class SharedCases(Case):
    def outputs(self, seed, *, sparse=False):
        g = Game(self, lines=LINES, sparse=sparse)
        wander(g, seed)
        g.terminal()
        g.strategy.finish()
        return g, {p.relative_to(g.root).as_posix(): p.read_bytes() for p in sorted(g.root.rglob("*")) if p.is_file()}

    def test_sixty_paths_repeat_and_ignore_empty_cuts_byte_for_byte(self):
        g, first = self.outputs(3)
        self.assertEqual(len(first), 2 * len(RUNS) + 3)
        self.assertEqual(len(g.board.policies), 60)
        self.assertEqual(self.outputs(3)[1], first)
        sparse = self.outputs(3, sparse=True)[1]
        for files in (first, sparse):  # The receipt alone names the last transport record.
            receipt = json.loads(files["content_receipt.json"])
            self.assertGreater(receipt.pop("terminal"), 0)
            files["content_receipt.json"] = receipt
        self.assertEqual(sparse, first)
        with patch("replay.strategy_sdk.load_snapshot", return_value=freeze(g.snapshot)):
            result = load_entrypoint("replay.strategies.hedged_maker:read_provisional")(g.root, g.config)
            self.assertEqual(len(result["manifest"]["results"]), 20)
            path = g.root / run_name(*RUNS[0]) / "maker.json"
            path.write_bytes(path.read_bytes().replace(b'"hedge_ns":"100000000"', b'"hedge_ns":"250000000"'))
            with self.assertRaises(ProtocolError):
                load_entrypoint("replay.strategies.hedged_maker:read_provisional")(g.root, g.config)

    def test_a_path_alone_equals_the_same_path_among_sixty(self):
        def run(seed, select):
            g = Game(self, lines=LINES, select=select)
            wander(g, seed)
            g.terminal()
            g.board.finish()
            result = {}
            for policy in g.board.policies:
                policy.output.flush()
                written = policy.output.writer.rows
                rows = [row for row in written if row[2] == policy.name]
                lots = {n: i for i, n in enumerate(
                    n for n, row in enumerate(written) if row[2] == policy.name and row[4] == "fill")}
                for row in rows:
                    if row[4] == "attempt":
                        row[5]["lots"] = [lots[n] for n in row[5]["lots"]]
                    elif row[4] in ("stop", "breach"):
                        row[5]["lot"] = lots.get(row[5]["lot"])
                    elif row[4] == "mark":
                        row[5]["fill"] = lots[row[5]["fill"]]
                result[policy.label] = rows, policy.ledger.close(policy.risk)
            return result
        everything = [f"{run_name(*r)}/{p}" for r in RUNS for p in "PNO"]
        filled = stages_seen = 0
        for seed in range(4):
            shared = run(seed, everything)
            for label in everything[seed::9]:
                alone = run(seed, [label])
                self.assertEqual(alone[label], shared[label], label)
            filled += sum(s["summaries"][-1]["filled"] > 0 for _, s in shared.values())
            stages_seen |= sum(1 << ("primary", "retry", "final", "flatten").index(row[5]["stage"])
                               for row in {r[5]["stage"]: r for rows, _ in shared.values() for r in rows
                                           if r[4] == "attempt"}.values())
        self.assertGreater(filled, 60)
        self.assertEqual(stages_seen, 15)

    def test_random_games_pass_the_strict_reader_in_every_run(self):
        digests = set()
        for seed in range(10, 14):
            _, files = self.outputs(seed)  # ``finish`` reads each run back with the money check.
            digests.add(sha256(b"".join(files.values())).hexdigest())
        self.assertEqual(len(digests), 4)


class InputCases(Case):
    def test_holds_match_the_shared_lookup_and_unknown_values_differ_by_venue(self):
        g = Game(self, select=["make_pm/on/100-100/N"], delay=1000)
        rows = g.inputs.delays
        self.assertEqual((rows["kalshi:K0"][-1][1], rows["polymarket:P0"]), (0, [(0, None), (0, 10**9)]))
        for book in g.p[0].books:
            self.assertEqual(execution_delays(g.snapshot, [book], 5), (rows["polymarket:P0"][-1][1],))

    def test_an_unmatched_event_still_reports_as_ineligible(self):
        g = Game(self, lines=("player_prop",))
        self.assertIsNone(g.board)
        g.terminal()
        g.strategy.finish()
        result = read_result(g.root / run_name(*RUNS[0]), reconcile=reconciler(g.snapshot))
        self.assertFalse(result.summaries["N", "policy", "event"]["eligible"])
        self.assertEqual({row[3] for row in result.coverage.values()}, {"family"})

    def test_config_is_closed_and_the_example_parses(self):
        from replay.strategies.hedged_maker import contract
        example = json.loads((Path(contract.__file__).parent / "config.example.json").read_text())
        self.assertEqual(contract.strategy_config(example), example)
        for change in ({"extra": 1}, {"protocol_sha256": "x"}, {"orders": {**example["orders"], "source": "guess"}}):
            with self.subTest(change=change), self.assertRaises(ProtocolError):
                contract.strategy_config({**example, **change})
        factory = load_entrypoint("replay.strategies.hedged_maker:build")
        self.assertEqual(factory.sections(example), frozenset(("record", "events")))


def full_game():
    """Two outcomes, one market per venue: the smallest outcomes document that makes a route."""
    from analysis.claims import claim_id, space_shape_id
    from analysis.outcome_space import Outcome, OutcomeSpace
    keys = ["away", "home"]
    shape = space_shape_id(OutcomeSpace("", "full_game", tuple(Outcome(k, {}) for k in keys), "EXHAUSTIVE", "", {}))
    claims = {k: claim_id([k], shape) for k in keys}
    terms = dict(status="observed", changes=[{"from": "1970-01-01T00:00:00Z", "taker_delay_ms": 0}])

    def market(name, subscriptions):
        sides = list(zip(("home", "away"), subscriptions))
        return dict(market_id=name, venue=name.split(":")[0], market_type="moneyline_2way", market_status="open",
                    subscription_ids=subscriptions, outcome_labels=[k for k, _ in sides], mask_status="MASKED",
                    reason=None, execution_terms=terms,
                    claims=[dict(claim_key=f"claim={i}", claim_id=claims[k]) for i, (k, _) in enumerate(sides)],
                    tokens=[dict(subscription_id=s, claim_key=f"claim={i}", negated=False)
                            for i, (_, s) in enumerate(sides)])
    return dict(version=2, bundle_id="bundle-1", event_id="event:d1:" + "a" * 64,
                identities=dict(claim_identity_version=2, claim_algebra_version=1), status="complete", diagnostics=[],
                participants=["Alpha", "Beta"],
                spaces=[dict(space_shape_id=shape, scope="full_game", coverage="EXHAUSTIVE", best_of=None,
                             outcome_keys=keys)],
                claims=sorted((dict(claim_id=c, space_shape_id=shape, outcome_keys=[k]) for k, c in claims.items()),
                              key=lambda row: row["claim_id"]),
                markets=[market("kalshi:series", ["series"]), market("polymarket:series", ["123", "987"])])


class Harness(coverage.Harness):
    """The shared package-test harness: a prepared context on disk and all sixty paths.

    With a ``pin`` it keeps the shared tests' short interval and scales, where nothing can trade.
    """

    def __init__(self, root, *, pin=None, **kwargs):
        def settings():
            value = preparation_config()
            for row in value["authorities"]:
                row.update(lane=row["venue"], price_scale="4", quantity_scale="2" if row["venue"] == "kalshi" else "6")
            if pin is None:
                value.update(start_ns="0", end_ns=str(END))
                value["occurrences"][0].update(start_ns="0", end_ns=str(END))
            return value

        def factory(context):
            self.cross_config = {**config({}), **context["config"]}
            return HedgedMaker({**context, "config": self.cross_config})
        with patch.object(coverage, "config", settings), patch.object(coverage, "build", factory), \
                patch.object(coverage, "prepare", lambda *a, **k: prepare(*a, **k, outcomes=lambda _: full_game())):
            super().__init__(root, pin=pin, mixed=True, **kwargs)
        self.risk, self.sparse = 0, False

    cut = Tape.cut

    def send(self, kind, body):
        """Fill in the transport evidence the short test tapes leave out, so every strategy accepts them."""
        if kind == "cut" and body["origin"]["kind"] == "group":
            ref = self.ref(int(body["origin"]["visible_ns"]))
            source = dict(epoch="one", anchor=ref, through=ref)
            body = {**body, "origin": {**body["origin"], "first": ref["address"], "last": ref["address"]},
                    "market_events": [{**e, "reference": {**ref, "address": {**ref["address"], **e["reference"]["address"]}}}
                                      for e in body["market_events"]],
                    "book_transitions": [t if t["decision"]["kind"] == "invalidation" else {**t, "dependency": source}
                                         for t in body["book_transitions"]]}
        return super().send(kind, body)

    def populate(self, seed=3):
        self.cut(0, window=True)
        self.k, self.p = [], []
        for sides, venue, books in ((self.k, "kalshi", (("kalshi:series", "outcome"), ("kalshi:series", "complement"))),
                                    (self.p, "polymarket", (("polymarket:123", "outcome"), ("polymarket:987", "outcome")))):
            side = Side(self, venue, 0)
            side.books = books
            sides.append(side)
        wander(self, seed)

    def finish(self):
        self.terminal()
        self.decoder.finish()
        self.strategy.finish()
        return load_entrypoint("replay.strategies.hedged_maker:read_provisional")(self.output, self.cross_config)


class PackageCases(Case):
    def test_the_shared_harness_trades(self):
        """The version digest is worthless unless its tape reaches fills, hedges and exits."""
        h = Harness(self.directory())
        h.populate()
        rows = h.finish()["summary"]["rows"]
        for name in ("filled", "paired", "exited"):
            self.assertGreater(sum(int(row[name]) for row in rows), 0, name)


if __name__ == "__main__":
    unittest.main()
