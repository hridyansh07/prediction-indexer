"""Hedged maker §7 output reader and the frozen §6 evaluator."""

from collections import Counter
from copy import deepcopy
from datetime import UTC, datetime
from fractions import Fraction
import hashlib
import io
import json
from pathlib import Path
from random import Random
import tempfile
import unittest
from unittest.mock import patch

from replay.preparation import digest, encoded
from replay.strategies.hedged_maker import evaluate as ev
from replay.strategies.hedged_maker.accounting import Ledger, Quoting
from replay.strategies.hedged_maker.output import (BASE, CELLS, DIRECTIONS, FAMILIES, HORIZONS, LAST, MS, PATHS,
                                                   SCENARIOS, SECOND, UNIT18, MakerWriter, Result, outcome_legs,
                                                   quoting_bodies, read_result, reconciler, summary_body, wire)
from replay.strategies.hedged_maker.risk import KALSHI_TAKER, PM_MAKER, Outcomes, Risk, concurrent_peak
from replay.streams.protocol import ProtocolError
from replay.tests.test_hedged_maker_pricing import snapshot

E18, CENT = UNIT18, 10**16
PROTOCOL = encoded(dict(thresholds_sha256=ev.THRESHOLDS.sha256, split_sha256=ev.THRESHOLDS.split_sha256))
LOCK = hashlib.sha256(PROTOCOL).hexdigest()
PM, KALSHI = "polymarket:P", "kalshi:K"
END = 100 * SECOND
X, Y = ["polymarket:X", "outcome"], ["kalshi:K", "complement"]
QTY = {"filled", "paired", "on_time", "exited", "held", "pending", "imputed", "missed", "flagged",
       "late5", "late30", "raw5", "raw30"}
MONEY = {"spread", "adverse", "slippage", "unattributed", "residual_floor", "maker_fees", "hedge_fees", "exit_fees"}


def body(family, **values):
    s = dict.fromkeys(("orders filled_orders filled imputed missed flagged paired on_time exited held pending late5 "
                       "late30 raw5 raw30 restarts excluded_ns overruns spread adverse slippage unattributed "
                       "residual_floor maker_fees hedge_fees exit_fees").split(), 0)
    s.update(family=family, blocks={}, peak_loss=None, peak_stress=None, peak_capital=None, voids=None,
             eligible=None, incomplete=False)
    s.update(values)
    net = sum(s[k] for k in MONEY if not k.endswith("fees")) - sum(s[k] for k in MONEY if k.endswith("fees"))
    s.setdefault("conditional", net)
    s.setdefault("net", None if s["incomplete"] else net)
    s.setdefault("without_imputed", net)
    if family == "event":
        s["peak_loss"], s["peak_stress"], s["peak_capital"] = 5 * E18, 6 * E18, [0, 0]
        s["eligible"] = True
        states = ("normal", "refund", "half")
        s["voids"] = [[k, p, net, net + 1, "home", 0] for k in states for p in states]
    return s


def quoting(t, path, family, orders=0, full=0, **over):
    """Every order rested a minute; those not completely filled were outbid and cancelled."""
    return [t, 0, path, "policy", "quoting", dict(
        family=family, rested=orders, rested_ns=orders * 60 * SECOND, filled=full,
        cancelled={"ok": orders - full} if orders > full else {}, rejected={}, censored={}, quote_blocks={},
        hedge_blocks={}) | over]


def summaries(t, path, mode="policy", **values):
    """All size in the moneyline; the event equals the family sum. Policy paths first say how they quoted."""
    orders, full = values.get("orders", 0), values.get("filled", 0) // (10 * E18)
    before = [quoting(t, path, f, *((orders, full) if f == "moneyline" else ()))
              for f in FAMILIES[:3]] if mode == "policy" else []
    return before + [[t, 0, path, mode, "summary", body(f, **(values if f in ("moneyline", "event") else
            {"incomplete": False, "net": None} if values.get("incomplete") else {}))] for f in FAMILIES]


def fill(path, t=10 * SECOND, qty=10_000_000, order=1, **over):
    return [t, 0, path, "policy", "fill", dict(id=order, market=PM, book=X, claim="c", price=4000, qty=qty,
            mode="at", trade=[5, 0, t], drop=[4, 1, t - 1], fee=0, flags=[], rested_ns=4 * SECOND, hedge_best=5400,
            hedge_last=5500, h0=5500, bid0=3900) | over]


def marks(path, t, lot):
    """The three readings after a fill at ``t``; ``lot`` is numbered like an attempt's."""
    return [[t + h, 0, path, "policy", "mark", dict(fill=lot, horizon_ns=h, bid=3900, ask=4100, reason="ok",
             hedge_bid=5300, hedge_ask=5600, hedge_reason="ok")] for h in HORIZONS]


def attempt(path, t, id, lots, qty, stage="primary", book=Y, limit=5900, **over):
    return [t, 0, path, "policy", "attempt", dict(id=id, lots=lots, stage=stage, book=book, qty=qty, limit=limit,
            delay_ns=0, due_ns=t + 100 * MS, reason="ok") | over]


def result(path, t, id, filled, remaining, taken, reason="ok", h0=(5500,), h1=5600):
    return [t, 0, path, "policy", "result", dict(id=id, filled=filled, remaining=remaining, h0=list(h0), h1=h1,
            taken=taken, reason=reason)]


def coverage(t=END, **rows):
    """Both markets of one admitted route, unless told otherwise."""
    found = {KALSHI: ("moneyline", 10, 10, None), PM: ("moneyline", 100, 95, None)}
    return [[t, 0, None, None, "coverage", dict(zip("market family prints linked reason".split(), [m, *row]))]
            for m, row in sorted((found | rows).items())]


def example():
    """§8.3 by hand. N pays 6 at .56 and 4 at .57; O's retry pays .59 for the last 4."""
    t = 10 * SECOND
    common = dict(orders=1, filled_orders=1, filled=10 * E18)
    done = dict(common, paired=10 * E18, on_time=10 * E18, spread=50 * CENT, adverse=-10 * CENT, hedge_fees=18 * CENT)
    unhedged = dict(common, held=10 * E18, late5=10 * E18, late30=10 * E18, raw5=10 * E18, raw30=10 * E18,
                    residual_floor=-4 * E18)
    return [*summaries(END, "P"), *summaries(END, "P", "unhedged"), fill("N"), fill("O"),  # sorted below
            attempt("N", t, 1, [0], 1000), attempt("O", t, 1, [1], 1000),
            result("N", t + 100 * MS, 1, 1000, 0, [[5600, 600, 10 * CENT], [5700, 400, 8 * CENT]]),
            result("O", t + 100 * MS, 1, 600, 400, [[5600, 600, 10 * CENT]], "partial"),
            attempt("O", t + 200 * MS, 2, [1], 400, "retry"),
            result("O", t + 300 * MS, 2, 400, 0, [[5900, 400, 8 * CENT]]),
            *summaries(END, "N", slippage=-4 * CENT, **done), *summaries(END, "N", "unhedged", **unhedged),
            *summaries(END, "O", slippage=-12 * CENT, **done), *summaries(END, "O", "unhedged", **unhedged), *coverage()]


def order(r):
    return r[0], (*PATHS, None).index(r[2]), r[3] == "unhedged", LAST.get(r[4], 0)


def ordered(rows):
    """Add the marks, sort into §7 order and remap lot references, which name the draft's fill order."""
    fills = [r for r in rows if r[4] == "fill"]
    rows = sorted([*rows, *(m for n, f in enumerate(fills) for m in marks(f[2], f[0], n))], key=order)
    number = {id(r): n for n, r in enumerate(rows)}
    remap = [number[id(f)] for f in fills]
    for r in rows:
        if r[4] == "attempt":
            r[5]["lots"] = [remap[i] for i in r[5]["lots"]]
        elif r[4] == "mark":
            r[5]["fill"] = remap[r[5]["fill"]]
    return rows


class OutputCase(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root, self.count = Path(scratch.name).resolve(), 0

    def publish(self, rows, *, raw=False, **over):
        self.count += 1
        root = self.root / str(self.count)
        root.mkdir()
        binding = dict(protocol_sha256=LOCK, event_id="game", shape_id="shape", direction="make_pm", scenario="on",
                       maker_ns=100 * MS, hedge_ns=100 * MS) | over
        writer = MakerWriter(root, **binding)
        for n, row in enumerate(rows):
            if raw:  # correctly hashed content that skips the writer's own checks
                writer.lines.append(row)
            else:
                self.assertEqual(writer.row(*row), n)
        writer.finish()
        return root

    def raw(self, rows):
        return [wire(dict(zip("n t_ns scope path mode kind body".split(), [n, *row]))) for n, row in enumerate(rows)]


class ReaderTests(OutputCase):
    def test_round_trip_and_reconcile_hook(self):
        seen = []
        root = self.publish(ordered(example()))
        got = read_result(root, expected_protocol=LOCK, reconcile=lambda m, rows, reader: seen.append((m, len(rows))))
        self.assertEqual(got.summaries["N", "policy", "event"]["net"], 18 * CENT)
        self.assertEqual(got.summaries["O", "policy", "event"]["net"], 10 * CENT)
        self.assertEqual(got.summaries["N", "unhedged", "event"]["net"], -4 * E18)
        self.assertEqual((seen[0][1], got.reconciled, got.cell), (8, True, BASE))
        self.assertEqual(got.filled_by_market, {"P": {}, "N": {PM: 10 * E18}, "O": {PM: 10 * E18}})
        self.assertEqual(got.coverage[PM], ("moneyline", 100, 95, None))
        self.assertFalse(read_result(root).reconciled)
        with self.assertRaisesRegex(ProtocolError, "protocol"):
            read_result(root, expected_protocol="b" * 64)

    def test_byte_identical_rewrite(self):
        a, b = (self.publish(ordered(example())) for _ in range(2))
        for name in ("maker.json", "maker.ndjson.zst"):
            self.assertEqual((a / name).read_bytes(), (b / name).read_bytes())
        self.assertEqual({p.name for p in a.iterdir()}, {"maker.json", "maker.ndjson.zst"})
        with self.assertRaisesRegex(ProtocolError, "existing"):
            MakerWriter(a, protocol_sha256=LOCK, event_id="game", shape_id=None, direction="make_pm", scenario="on",
                        maker_ns=100 * MS, hedge_ns=100 * MS)

    def test_damaged_frames(self):
        for damage in (lambda b: b[:-1], lambda b: b[:len(b) // 2], lambda b: b + b"\0", lambda b: b + b,
                       lambda b: b[:40] + bytes([b[40] ^ 1]) + b[41:]):
            root = self.publish(ordered(example()))
            path = root / "maker.ndjson.zst"
            path.write_bytes(damage(path.read_bytes()))
            with self.assertRaises(ProtocolError):
                read_result(root)

    def test_manifest(self):
        root = self.publish(ordered(example()))
        path = root / "maker.json"
        good = json.loads(path.read_bytes())
        for change in (dict(version=True), dict(version=2), dict(scenario="both"), dict(maker_ns="1"),
                       dict(maker_ns=100 * MS), dict(event_id=""), dict(extra=1), dict(protocol_sha256="A" * 64),
                       dict(stream={**good["stream"], "logical": {**good["stream"]["logical"], "records": 33}}),
                       dict(stream={**good["stream"], "logical": {**good["stream"]["logical"], "records": True}})):
            path.write_bytes(encoded(good | change) + b"\n")
            with self.subTest(change=change), self.assertRaises(ProtocolError):
                read_result(root)
        path.write_bytes(json.dumps(good).encode())
        with self.assertRaisesRegex(ProtocolError, "canonical"):
            read_result(root)

    def test_rehashed_mutations_are_rejected(self):
        """Every mutation is written with a valid hash, so only the content check can catch it."""
        def at(rows, kind, path="N", nth=0, mode="policy", family=None):
            return [r for r in rows if (r["kind"], r["path"], r["mode"]) == (kind, path, mode)
                    and family in (None, r["body"].get("family"))][nth]

        def set_(kind, name, value, **where):
            return lambda rows: at(rows, kind, **where)["body"].__setitem__(name, value)

        def both(name, value, **where):
            def change(rows):
                for family in ("moneyline", "event"):
                    at(rows, "summary", family=family, **where)["body"][name] = value
            return change

        def several(*changes):
            return lambda rows: [change(rows) for change in changes]

        cases = {
            "closed schema": [lambda r: r[0].pop("scope"), lambda r: r[0].update(x="1"),
                              lambda r: at(r, "fill")["body"].pop("fee"), lambda r: at(r, "fill")["body"].update(x=None)],
            "contiguous": [lambda r: r[3].update(n="4"), lambda r: r.pop(0)],
            "row order": [lambda r: r[0].update(t_ns=str(END + 1))],
            "scope order": [lambda r: r[0].update(scope="1")],
            "": [lambda r: r[0].update(n=0), lambda r: r[0].update(t_ns=True), lambda r: r[0].update(path="Q"),
                 set_("fill", "qty", 10_000_000), set_("fill", "qty", True), set_("fill", "qty", "010000000"),
                 set_("fill", "mode", "near"), set_("summary", "restarts", False, family="total")],
            "canonical signed": [set_("fill", "fee", "-0"), set_("fill", "fee", None)],
            "price range": [set_("fill", "price", "10000"), set_("fill", "price", "0")],
            "maker venue": [set_("fill", "book", Y)],
            "fill evidence": [set_("fill", "trade", None), set_("fill", "mode", "imputed")],
            "future evidence": [set_("fill", "trade", ["1", "0", str(11 * SECOND)])],
            "fill flags": [set_("fill", "flags", ["size", "dust"]), set_("fill", "flags", ["dust", "dust"])],
            "lot reference": [set_("attempt", "lots", ["99"]), set_("attempt", "lots", []),
                              set_("attempt", "lots", ["2"])],
            "sale stage": [set_("attempt", "book", X)],
            "attempt route": [set_("attempt", "book", ["polymarket:Z", "outcome"])],
            "over-assigns": [set_("attempt", "qty", "1001")],
            "attempt arrival": [set_("attempt", "due_ns", str(10 * SECOND)), set_("attempt", "delay_ns", None)],
            "result reference": [set_("result", "id", "7")],
            "one origin mark": [set_("result", "h0", [])],
            "result quantity": [set_("result", "remaining", "1")],
            "result reason": [set_("result", "reason", "partial")],
            "unknown result": [several(set_("result", "filled", None), set_("result", "remaining", None))],
            "taken quantity": [set_("result", "taken", [["5600", "600", "0"]])],
            "buy level": [set_("result", "taken", [["5700", "400", "0"], ["5600", "600", "0"]]),
                          set_("attempt", "limit", "5600")],
            "one result per attempt": [lambda r: at(r, "attempt", "O", 1) and self.drop(r, at(r, "result", "O", 1))],
            "missing summary": [lambda r: r.__delitem__(slice(-10, None))],
            "coverage after summaries": [lambda r: self.drop_all(r, "summary"),
                                         lambda r: r[-1].update(t_ns=str(END + 1))],
            "coverage order": [lambda r: r[-1]["body"].update(market=KALSHI)],
            "path independent": [lambda r: r[-1].update(path="P")],
            "admitted coverage": [lambda r: r[-1]["body"].update(linked="101"),
                                  lambda r: r[-1]["body"].update(prints=None),
                                  lambda r: r[-1]["body"].update(family=None)],
            "excluded coverage": [lambda r: r[-1]["body"].update(reason="alias")],
            "not covered": [lambda r: r.pop(), lambda r: r[-1]["body"].update(market="polymarket:Z")],
            "one eligibility": [set_("summary", "eligible", False, family="event")],
            "eligible flag": [set_("summary", "eligible", None, family="event")],
            "without a route": [lambda r: self.drop(r, r[-2])],
            "ineligible event acted": [lambda r: [x["body"].update(eligible=False) for x in r
                                                  if x["body"].get("family") == "event"]],
            "worst key": [lambda r: at(r, "summary", family="event")["body"]["voids"][0].__setitem__(4, None)],
            "row total: peak_capital": [set_("summary", "peak_capital", ["1", "0"], family="event")],
            "summary order": [lambda r: self.drop(r, at(r, "summary", family="spread"))],
            "size conservation": [both("held", "1")],
            "family sum: filled": [several(set_("summary", "filled", str(11 * E18), family="event"),
                                           set_("summary", "held", str(E18), family="event"))],
            "row total: filled": [several(both("filled", str(11 * E18)), both("held", str(E18)))],
            "row total: paired": [several(both("paired", str(9 * E18)), both("on_time", str(9 * E18)),
                                          both("exited", str(E18)))],
            "row total: hedge_fees": [several(both("hedge_fees", str(17 * CENT)),
                                              *(both(k, str(19 * CENT)) for k in ("net", "conditional",
                                                                                  "without_imputed")),
                                              lambda r: self.voids(r, 19 * CENT))],
            "net attribution": [both("spread", str(51 * CENT))],
            "net completeness": [both("net", None)],
            "event completeness": [set_("summary", "incomplete", True, family="moneyline")],
            "incomplete flag": [set_("summary", "incomplete", "false", family="event")],
            "event-only": [set_("summary", "peak_loss", "0", family="total")],
            "stress peak": [set_("summary", "peak_loss", str(7 * E18), family="event")],
            "nine void": [lambda r: at(r, "summary", family="event")["body"]["voids"].pop()],
            "void stress": [lambda r: at(r, "summary", family="event")["body"]["voids"][3].__setitem__(5, "1"),
                            lambda r: at(r, "summary", family="event")["body"]["voids"].reverse()],
            "block counters": [both("blocks", {"rain": "1"}), both("blocks", {"fee": "0"})],
            "quoted hedge": [set_("fill", "hedge_last", "5300"), set_("fill", "hedge_best", "5901")],
            "before the order rested": [set_("fill", "rested_ns", None)],
            "rest time": [set_("fill", "rested_ns", str(11 * SECOND))],
            "origin mark changed": [set_("fill", "h0", "5400"), set_("result", "h0", ["5400"]),
                                    set_("result", "h0", [None])],
            "mark reference": [set_("mark", "fill", "2"), set_("mark", "fill", "1"), set_("mark", "horizon_ns", "2"),
                               lambda r: r.insert(r.index(at(r, "mark")) + 1, deepcopy(at(r, "mark")))
                               or self.renumber(r)],
            "mark time": [lambda r: at(r, "mark").update(t_ns=str(11 * SECOND - 1)),
                          set_("mark", "horizon_ns", str(5 * SECOND)), several(
                *(set_("mark", k, v) for k, v in (("bid", None), ("ask", None), ("reason", "end"), ("hedge_bid", None),
                                                  ("hedge_ask", None), ("hedge_reason", "end"))))],
            "mark after the end": [several(set_("mark", "reason", "end"), set_("mark", "bid", None),
                                           set_("mark", "ask", None))],
            "unreadable mark": [set_("mark", "reason", "stale"), set_("mark", "hedge_reason", "book")],
            "crossed mark": [set_("mark", "ask", "3900")],
            "marks differ": [set_("mark", "bid", "3800"), several(
                set_("mark", "reason", "stale"), set_("mark", "bid", None), set_("mark", "ask", None))],
            "marks for every fill": [lambda r: self.drop(r, at(r, "mark", nth=2))],
            "quoting order": [set_("quoting", "family", "spread"), lambda r: self.drop(r, at(r, "quoting"))],
            "missing quoting": [lambda r: self.drop(r, at(r, "quoting", nth=2))],
            "quoting reasons": [set_("quoting", "cancelled", {"rain": "1"}),
                                set_("quoting", "quote_blocks", {"recovery": "1"})],
            "quoting counters": [set_("quoting", "rejected", {"miss": "0"})],
            "every order ends once": [set_("quoting", "cancelled", {"ok": "1"}), set_("quoting", "filled", "0")],
            "completely filled": [several(set_("quoting", "filled", "0"), set_("quoting", "cancelled", {"ok": "1"}))],
            "rested orders": [set_("quoting", "rested", "0"), set_("quoting", "rested", "2")],
            "resting time": [set_("quoting", "rested_ns", str(4 * SECOND - 1)),
                             set_("quoting", "rested_ns", "1", nth=1)],
            "refusals by side": [both("blocks", {"fee": "1"}), set_("quoting", "hedge_blocks", {"fee": "1"}),
                                 several(set_("summary", "blocks", {"fee": "2"}, family="moneyline"),
                                         set_("quoting", "hedge_blocks", {"fee": "1"}),
                                         set_("quoting", "quote_blocks", {"fee": "1"}))],
            "inherited lots": [lambda r: at(r, "summary", mode="unhedged", family="event") and [
                at(r, "summary", mode="unhedged", family=f)["body"].update(orders="2") for f in ("moneyline", "event")]],
        }
        clean = self.raw(ordered(example()))
        read_result(self.publish(clean, raw=True))
        for message, changes in cases.items():
            for i, change in enumerate(changes):
                rows = deepcopy(clean)
                change(rows)
                with self.subTest(message=message, i=i), self.assertRaisesRegex(ProtocolError, message):
                    read_result(self.publish(rows, raw=True))

    @staticmethod
    def renumber(rows):
        for n, row in enumerate(rows):
            row["n"] = str(n)

    def drop(self, rows, row):
        rows.remove(row)
        self.renumber(rows)

    def drop_all(self, rows, kind):
        rows[:] = [r for r in rows if r["kind"] != kind]
        self.renumber(rows)

    @staticmethod
    def voids(rows, net):
        for r in rows:
            if (r["kind"], r["path"], r["mode"], r["body"].get("family")) == ("summary", "N", "policy", "event"):
                for v in r["body"]["voids"]:
                    v[2], v[3] = str(net), str(net + 1)

    def cell(self, rows, n_values):
        """A non-base cell where only N acts."""
        return ordered([*rows, *summaries(END, "P"), *summaries(END, "N", **n_values), *summaries(END, "O"), *coverage()])

    def read(self, rows, **over):
        return read_result(self.publish(rows, hedge_ns=250 * MS, **over))

    def test_exit_dust_late_and_flags(self):
        t = 10 * SECOND
        rows = [fill("N", qty=5_500_000, flags=["dust"]),
                attempt("N", t + 2 * SECOND, 1, [0], 5_000_000, "final", X, 3500, due_ns=t + 2 * SECOND + 250 * MS),
                result("N", t + 2 * SECOND + 250 * MS, 1, 5_000_000, 0, [[3900, 5_000_000, CENT]], h0=[3900], h1=3900)]
        half = E18 // 2
        good = dict(orders=2, filled_orders=1, filled=11 * half, exited=5 * E18, held=half, flagged=11 * half,
                    late5=half, late30=half, raw5=half, raw30=half, spread=-5 * CENT, residual_floor=-20 * CENT,
                    exit_fees=CENT)
        got = self.read(self.cell(deepcopy(rows), good))
        self.assertEqual(got.summaries["N", "policy", "event"]["net"], -26 * CENT)
        for change, message in ((dict(flagged=0), "flagged"), (dict(late5=0, raw5=0, late30=0, raw30=0), "raw5"),
                                (dict(late30=0, raw30=0), "raw30")):
            with self.subTest(message), self.assertRaisesRegex(ProtocolError, "row total: " + message):
                self.read(self.cell(deepcopy(rows), good | change))

    def test_on_time_uses_real_elapsed_time(self):
        def run(sent, on_time):
            return self.read(self.cell(
                [fill("N"), attempt("N", sent, 1, [0], 1000, "retry", due_ns=sent + 250 * MS),
                 result("N", sent + 250 * MS, 1, 1000, 0, [[5500, 1000, 0]], h1=5500)],
                dict(orders=1, filled_orders=1, filled=10 * E18, paired=10 * E18, on_time=on_time, spread=50 * CENT)))
        edge = 12 * SECOND - 250 * MS
        run(edge, 10 * E18)
        run(edge + 1, 0)
        with self.assertRaisesRegex(ProtocolError, "on_time"):
            run(edge + 1, 10 * E18)

    def test_unknown_execution_is_pending_and_incomplete(self):
        t = 10 * SECOND
        rows = [fill("N"), attempt("N", t, 1, [0], 1000, due_ns=t + 250 * MS),
                result("N", t + 250 * MS, 1, None, None, [], "unknown")]
        late = dict.fromkeys(("late5", "late30", "raw5", "raw30"), 10 * E18)
        good = dict(orders=1, filled_orders=1, filled=10 * E18, pending=10 * E18, residual_floor=-4 * E18, **late)
        got = self.read(self.cell(deepcopy(rows), good | dict(incomplete=True)))
        self.assertIsNone(got.summaries["N", "policy", "event"]["net"])
        self.assertEqual(got.summaries["N", "policy", "event"]["conditional"], -4 * E18)
        with self.assertRaisesRegex(ProtocolError, "pending exposure"):
            self.read(self.cell(deepcopy(rows), good))

    def test_breach_and_missing_mark_reach_the_evaluator(self):
        t = 10 * SECOND
        breach = [t, 0, "N", "policy", "breach", dict(market=None, lot=0, reason="loss", observed=31, limit=30)]
        rows = [fill("N", h0=None), breach, attempt("N", t, 1, [0], 1000, due_ns=t + 250 * MS),
                result("N", t + 250 * MS, 1, 1000, 0, [[5500, 1000, 0]], h0=[None], h1=None)]
        values = dict(orders=1, filled_orders=1, filled=10 * E18, paired=10 * E18, unattributed=50 * CENT)
        got = self.read(self.cell(deepcopy(rows), values))
        self.assertEqual((got.breaches["N"], got.unattributed_results), (Counter(loss=1), {"P": 0, "N": 1, "O": 0}))
        rows[1][5]["observed"] = 30
        with self.assertRaisesRegex(ProtocolError, "breach exceeds"):
            self.read(self.cell(rows, values))

    def test_capital_rows(self):
        def capital(t, venue, high, end):
            return [t, 0, "N", "policy", "capital", dict(venue=venue, high=high, end=end)]

        def run(*logs, peak=(4, 7)):
            rows = [*logs, *summaries(END, "P"), *summaries(END, "N"), *summaries(END, "O"), *coverage()]
            for row in rows:
                if row[2:5] == ["N", "policy", "summary"] and row[5]["family"] == "event":
                    row[5]["peak_capital"] = list(peak)
            return self.read(rows)
        good = [capital(1, "kalshi", 4, 0), capital(1, "polymarket", 5, 5), capital(2, "polymarket", 7, 6)]
        self.assertEqual(list(run(*good).capital()), [(1, "N", "kalshi", 4, 0), (1, "N", "polymarket", 5, 5),
                                                      (2, "N", "polymarket", 7, 6)])
        # Credited sales can exceed what is still in use. Peaks start from nothing in use.
        credited = [capital(1, "kalshi", 4, -3), capital(2, "kalshi", -1, -2), capital(2, "polymarket", -5, -5)]
        self.assertEqual([row[2:] for row in run(*credited, peak=(4, 0)).capital()],
                         [("kalshi", 4, -3), ("kalshi", -1, -2), ("polymarket", -5, -5)])
        for rows, message in ((good[:2], "peak_capital"), ([*good, good[-1]], "one capital row"),
                              ([capital(1, "kalshi", 4, 5)], "capital high")):
            with self.subTest(message), self.assertRaisesRegex(ProtocolError, message):
                run(*rows)

    def test_inactive_output_without_an_outcome_shape(self):
        rows = [r for p in PATHS for r in summaries(END, p)]
        for row in rows:
            if row[5]["family"] == "event":
                row[5]["eligible"] = False
                for void in row[5]["voids"]:
                    void[3], void[4] = void[2], None
        shut = {KALSHI: (None, None, None, "outcomes_unavailable"), PM: (None, None, None, "outcomes_unavailable")}
        root = self.publish([*rows, *coverage(**shut)], shape_id=None, hedge_ns=250 * MS)
        for outcomes in (dict(provider=None, document=None), dict(provider="universe", document=dict(event_id="game"))):
            got = read_result(root, reconcile=reconciler(dict(outcomes=outcomes)))
        self.assertFalse(got.summaries["N", "policy", "event"]["eligible"])

    def test_ledger_summary_scaling(self):
        got = summary_body(dict(family="event", orders=3, filled_orders=2, filled=7, late5=1, net=9, blocks={}), True)
        self.assertEqual(got, dict(family="event", orders=3, filled_orders=2, filled=7 * 10**12, late5=10**12,
                                   net=9, blocks={}, eligible=True))


def roster(count, block="development"):
    sports, hour = ("basketball", "ice_hockey", "american_football"), 17 if block == "development" else 18
    return {f"{block}-{i:02}": ev.Game(f"{block}-{i:02}", sports[i % 3],
            datetime(2026, 12, 19 if block == "development" else 20, hour + i % 2, tzinfo=UTC), block)
            for i in range(count)}


class Block:
    """A passing synthetic block: 4 orders, 20 units and +1 net per game, path and cell."""

    def __init__(self, count=30, block="development"):
        self.games, self.block = roster(count, block), block
        self.ids = sorted(self.games)
        good = dict(orders=5, filled_orders=4, filled=20 * E18, paired=20 * E18, on_time=20 * E18, net=E18,
                    conditional=E18, without_imputed=E18, spread=E18)
        self.runs = {}
        for i, key in enumerate((e, d, s, c) for e in self.ids for d in DIRECTIONS for s in SCENARIOS for c in CELLS):
            rows = {}
            for path in PATHS:
                for mode in ("policy", "unhedged") if key[3] == BASE else ("policy",):
                    for family in FAMILIES:
                        rows[path, mode, family] = body(family, **(good if family in ("moneyline", "event") else {}))
            manifest = dict(protocol_sha256=LOCK, event_id=key[0], direction=key[1], scenario=key[2],
                            maker_ns=str(key[3][0]), hedge_ns=str(key[3][1]))
            self.runs[key] = Result(manifest, f"{i:064x}", rows, {p: Counter() for p in PATHS}, {},
                                    {p: {self.market(key[1]): 20 * E18} for p in PATHS},
                                    {m: ("moneyline", 100, 95, None) for m in (KALSHI, PM)}, tuple, True)
        self.evidence = dict(version=1, events=[
            dict(event_id=e, settlement_verified=True, maker_scenario="on", maker_evidence_sha256="c" * 64)
            for e in self.ids])

    @staticmethod
    def market(direction):
        return PM if direction == "make_pm" else KALSHI

    def cover(self, game, market, *row):
        for key, run in self.runs.items():
            if key[0] == self.ids[game]:
                run.coverage[market] = row

    def ineligible(self, games):
        """No eligible route: every run of the game is empty."""
        for key, run in self.runs.items():
            if key[0] in {self.ids[g] for g in games}:
                for where, row in run.summaries.items():
                    run.summaries[where] = body(where[2]) | (dict(eligible=False) if where[2] == "event" else {})
                for path in PATHS:
                    run.filled_by_market[path] = {}

    def set(self, game, name, value, cell=BASE, path="N", direction="make_pm", scenario="on"):
        summary = self.runs[self.ids[game], direction, scenario, cell].summaries[path, "policy", "event"]
        summary[name] = value

    def nets(self, values, cell=BASE, path="N"):
        for i, value in enumerate(values):
            self.set(i, "net", value * E18, cell, path)

    def report(self, **over):
        return ev.evaluate(self.runs.values(), self.games, self.block, **(dict(evidence=self.evidence, protocol=PROTOCOL) | over))

    def failed(self, direction="make_pm"):
        got = self.report()["directions"][direction]
        return got["verdict"], [(r["rule"], r["cell"], r["path"]) for r in got["failed"]]


GATED = [(BASE, "P"), (BASE, "N"), (BASE, "O"), *((c, "N") for c in CELLS[1:4])]


class EvaluatorTests(unittest.TestCase):
    def test_clean_block_goes_and_directions_are_independent(self):
        b = Block()
        self.assertEqual((b.failed(), b.failed("make_k")), (("go", []), ("go", [])))
        b.set(0, "late30", 1)
        self.assertEqual((b.failed()[0], b.failed("make_k")[0]), ("no_go", "go"))

    def test_every_gate_alone_at_its_boundary(self):
        # 30 games x 20 units: 600 filled. (rule, field, last passing block total, first failing, verdict)
        cases = [("paired_within_2s", "on_time", 570 * E18, 570 * E18 - 1, "no_go", GATED),
                 ("unresolved_5s", "late5", 6 * E18, 6 * E18 + 1, "no_go", GATED),
                 ("unresolved_30s", "late30", 0, 1, "no_go", GATED),
                 ("imputed_share", "imputed", 60 * E18, 60 * E18 + 1, "insufficient", [g for g in GATED if g[1] == "N"]),
                 ("missed_share", "missed", 6 * E18, 6 * E18 + 1, "insufficient", [g for g in GATED if g[1] == "N"]),
                 ("clean_size", "flagged", 60 * E18, 60 * E18 + 1, "insufficient", [(BASE, "N"), (CELLS[3], "N")]),
                 ("complete_execution", "pending", 0, 1, "insufficient", GATED)]
        b = Block()
        for rule, name, good, bad, verdict, gates in cases:
            default = b.runs[b.ids[0], "make_pm", "on", BASE].summaries["N", "policy", "event"][name]
            for cell, path in gates:
                for i in range(1, 30):
                    b.set(i, name, 0, cell, path)
                b.set(0, name, good, cell, path)
                with self.subTest(rule, cell=cell, path=path):
                    self.assertEqual(b.failed(), ("go", []))
                    b.set(0, name, bad, cell, path)
                    self.assertEqual(b.failed(), (verdict, [(rule, ev._label(cell), path)]))
                for i in range(30):
                    b.set(i, name, default, cell, path)
        self.assertEqual(b.failed(), ("go", []))

    def test_report_only_paths_never_gate(self):
        b = Block()
        for cell, path in ((CELLS[1], "P"), (CELLS[2], "O"), (CELLS[4], "N")):
            for name, value in (("late30", 5 * E18), ("net", -100 * E18), ("missed", 20 * E18)):
                b.set(0, name, value, cell, path)
        b.runs[b.ids[0], "make_pm", "on", CELLS[4]].breaches["N"]["loss"] = 1
        self.assertEqual(b.failed(), ("go", []))

    def test_breaches(self):
        for cell, path in GATED:
            for reason in ("quantity", "capital", "loss"):
                b = Block()
                b.runs[b.ids[3], "make_pm", "on", cell].breaches[path][reason] = 1
                self.assertEqual(b.failed(), ("no_go", [("hard_limits", ev._label(cell), path)]))
        for name, good, bad in (("peak_loss", 30 * E18, 30 * E18 + 1), ("peak_stress", 30 * E18, 30 * E18 + 1),
                                ("peak_capital", (1000 * E18, 0), (0, 1000 * E18 + 1))):
            b = Block()
            b.set(0, name, good)
            self.assertEqual(b.failed(), ("go", []))
            b.set(0, name, bad)
            self.assertEqual(b.failed(), ("no_go", [("hard_limits", "100/100", "N")]))

    def test_support_boundaries(self):
        def idle(b, games, cell, path):
            for i in games:
                for name in ("filled", "filled_orders", "paired", "on_time", "net"):
                    b.set(i, name, 0, cell, path)

        for cell in CELLS[:4]:
            b = Block()
            idle(b, range(20, 30), cell, "N")
            for i in range(20):  # 20 games x 5 orders = 100, 20 x 25 = 500 units, both exact
                for name, value in (("filled_orders", 5), ("filled", 25 * E18), ("on_time", 25 * E18)):
                    b.set(i, name, value, cell, "N")
                b.runs[b.ids[i], "make_pm", "on", cell].filled_by_market["N"][PM] = 25 * E18
            self.assertEqual(b.failed(), ("go", []))
            b.set(0, "filled_orders", 4, cell, "N")
            self.assertEqual(b.failed(), ("insufficient", [("filled_orders", ev._label(cell), "N")]))
            b.set(0, "filled_orders", 5, cell, "N")
            b.set(0, "filled", 25 * E18 - 1, cell, "N")
            self.assertEqual(b.failed(), ("insufficient", [("filled_units", ev._label(cell), "N")]))
            for name, value in (("filled", 50 * E18), ("filled_orders", 10), ("on_time", 50 * E18)):
                b.set(1, name, value, cell, "N")
            idle(b, [0], cell, "N")
            self.assertEqual(b.failed(), ("insufficient", [("active_games", ev._label(cell), "N")]))
        b = Block()
        idle(b, range(10, 30), BASE, "P")
        self.assertEqual(b.failed(), ("go", []))
        idle(b, [9], BASE, "P")
        self.assertEqual(b.failed(), ("insufficient", [("active_games", "100/100", "P")]))
        self.assertEqual(Block(29).failed(), ("insufficient", [("eligible_games", None, None)]))

    def test_external_evidence(self):
        b = Block()
        got = b.report(evidence=None)["directions"]
        self.assertEqual([r["rule"] for r in got["make_pm"]["failed"]], ["settlement_verified"])
        self.assertEqual([r["rule"] for r in got["make_k"]["failed"]], ["settlement_verified", "maker_fee_evidence"])
        self.assertEqual({got[d]["verdict"] for d in got}, {"insufficient"})
        b.evidence["events"][0].update(maker_scenario=None, maker_evidence_sha256=None)
        self.assertEqual((b.failed()[0], b.failed("make_k")),
                         ("go", ("insufficient", [("maker_fee_evidence", None, None)])))
        b.evidence["events"][0]["settlement_verified"] = False
        self.assertEqual(b.failed(), ("insufficient", [("settlement_verified", None, None)]))

    def test_eligibility(self):
        b = Block(31)
        b.ineligible([4])
        b.evidence["events"][4]["settlement_verified"] = False  # nothing to settle
        self.assertEqual((b.failed(), b.failed("make_k")), (("go", []), ("go", [])))
        report = b.report()
        self.assertEqual((report["games"], report["eligible_games"], report["ineligible"]), (31, 30, [b.ids[4]]))
        self.assertEqual(report["directions"]["make_pm"]["cells"][1]["mean"], str(E18))  # not diluted by a zero
        b.ineligible([4, 5])
        self.assertEqual(b.failed(), ("insufficient", [("eligible_games", None, None)]))
        b.runs[b.ids[0], "make_k", "off", CELLS[4]].summaries["N", "policy", "event"]["eligible"] = False
        with self.assertRaisesRegex(ProtocolError, "public facts differ"):
            b.report()

    def test_linkage(self):
        b = Block()  # 30 markets x 100 prints, 95 linked: exactly 95% everywhere
        b.cover(0, "polymarket:quiet", "total", 0, 0, None)
        b.cover(0, "polymarket:other", None, None, None, "family")
        self.assertEqual((b.failed(), b.failed("make_k")), (("go", []), ("go", [])))
        self.assertEqual(b.report()["excluded_markets"], {"family": 1})
        b.cover(0, PM, "moneyline", 100, 94, None)  # 2849/3000 pooled, and 580/600 units still in good markets
        got = b.report()["directions"]
        self.assertEqual([(r["rule"], r["cell"], r["observed"]) for r in got["make_pm"]["failed"]],
                         [("print_linkage", c, dict(part="2849", whole="3000")) for c in ("100/100", "250/250")])
        self.assertEqual(got["make_pm"]["markets_below_linkage"], [[b.ids[0], PM, "100", "94"]])
        self.assertEqual(got["make_k"]["verdict"], "go")  # the other maker venue is unaffected
        b.cover(1, PM, "moneyline", 100, 96, None)  # pooled back to exactly 95%
        self.assertEqual(b.failed(), ("go", []))
        fills = b.runs[b.ids[0], "make_pm", "on", BASE].filled_by_market["N"]
        other = b.runs[b.ids[1], "make_pm", "on", BASE].filled_by_market["N"]
        fills[PM], other[PM] = 30 * E18, 10 * E18  # 570/600 in good markets, exact
        self.assertEqual(b.failed(), ("go", []))
        fills[PM], other[PM] = 30 * E18 + 1, 10 * E18 - 1
        self.assertEqual(b.failed(), ("insufficient", [("filled_in_linked_markets", "100/100", "N")]))

    def test_dated_fee_scenario_selects_the_make_k_run(self):
        b = Block()
        b.evidence["events"][0]["maker_scenario"] = "off"
        b.set(0, "late30", 1, direction="make_k", scenario="on")
        b.set(0, "late30", 1, direction="make_pm", scenario="off")
        self.assertEqual((b.failed(), b.failed("make_k")), (("go", []), ("go", [])))
        b.set(0, "late30", 1, direction="make_k", scenario="off")
        self.assertEqual(b.failed("make_k"), ("no_go", [("unresolved_30s", "100/100", "N")]))

    def test_concurrent_capital_matches_the_risk_rule(self):
        rng, logs = Random(5), []
        for _ in range(6):
            now, end, log = 0, 0, []
            for _ in range(40):
                now += rng.randrange(1, 4)
                end = rng.randrange(-15, 50)  # Below zero once sales bring in more than is in use.
                log.append([now, max(end, rng.randrange(-15, 60)), end])
            logs.append(log)
        runs = [Result({}, "", {}, capital=lambda log=log: iter([(t, "N", "kalshi", h, e) for t, h, e in log]))
                for log in logs]
        got = ev.concurrent_capital(runs)
        self.assertEqual(got["N"], dict(kalshi=concurrent_peak(logs), polymarket=0))
        self.assertGreater(got["N"]["kalshi"], max(h for log in logs for _, h, _ in log))
        # Two games of 6 overlap at t=2 only: 6 + 6, although one leaves then.
        a, b = [[1, 6, 6], [2, 6, 0]], [[2, 6, 6], [3, 6, 0]]
        self.assertEqual(ev.concurrent_capital([Result({}, "", {}, capital=lambda x=x: iter(
            [(t, "P", "polymarket", h, e) for t, h, e in x])) for x in (a, b)])["P"]["polymarket"], 12)
        # Cash one game brought in offsets what another uses at that venue, never below nothing.
        for logs, peak in (([[[1, 0, -4]], [[2, 6, 6]]], 2), ([[[1, -4, -4]]], 0)):
            self.assertEqual(ev.concurrent_capital([Result({}, "", {}, capital=lambda x=x: iter(
                [(t, "P", "polymarket", h, e) for t, h, e in x])) for x in logs])["P"]["polymarket"], peak)
            self.assertEqual(concurrent_peak(logs), peak)

    def test_unknown_exposure_and_attribution(self):
        b = Block()
        b.set(4, "net", None)
        b.set(4, "incomplete", True)
        got = b.report()["directions"]["make_pm"]
        self.assertEqual(got["verdict"], "insufficient")
        rules = {(r["rule"], r["path"]): r for r in got["failed"]}
        self.assertEqual(rules["known_exposure", "N"]["observed"], [b.ids[4]])
        self.assertIsNone(rules["neutral_total", "N"]["observed"])  # never replaced by zero
        cell = got["cells"][1]
        self.assertEqual((cell["path"], cell["total"], cell["interval90"]), ("N", None, None))
        self.assertEqual(cell["conditional_total"], str(30 * E18))
        b = Block()
        b.runs[b.ids[0], "make_pm", "on", BASE].unattributed_results["O"] = 1
        self.assertEqual(b.failed(), ("insufficient", [("complete_attribution", "100/100", "O")]))

    def test_precedence_reports_every_failure(self):
        b = Block()
        b.nets([-1] * 30)
        b.set(0, "late30", E18)
        self.assertEqual(b.failed()[0], "no_go")
        b.set(0, "pending", 1)  # inadequate evidence outranks timing and performance
        verdict, failed = b.failed()
        self.assertEqual(verdict, "insufficient")
        self.assertEqual([f[0] for f in failed], ["unresolved_30s", "complete_execution", "neutral_total",
                                                  "neutral_interval", "concentration"])
        b.runs[b.ids[0], "make_pm", "on", BASE].breaches["N"]["loss"] = 1  # a breach outranks both
        self.assertEqual(b.failed()[0], "no_go")

    def test_performance_gates(self):
        rows = lambda b: {r["rule"]: r for r in b.report()["directions"]["make_pm"]["rules"]  # noqa: E731
                          if r["cell"] == "100/100" and r["path"] == "N"}
        b = Block()
        b.nets([6, 5, -1] + [0] * 27)
        got = rows(b)["concentration"]  # 5 x 6 = 30 > 2 x 10 = 20
        self.assertEqual((got["passed"], got["observed"]), (False, dict(max=str(6 * E18), sum=str(10 * E18))))
        b.nets([4, 3, 3] + [0] * 27)  # exactly 40%
        self.assertTrue(rows(b)["concentration"]["passed"])
        b.set(0, "net", 4 * E18 + 2)
        self.assertFalse(rows(b)["concentration"]["passed"])
        b.nets([1, -1] + [0] * 28)
        self.assertFalse(rows(b)["neutral_total"]["passed"])
        # 29 wins of 1 and one loss of 26 leave +3, unconcentrated, but not robustly positive.
        b.nets([1] * 29 + [-26])
        self.assertEqual(b.failed(), ("no_go", [("neutral_interval", "100/100", "N")]))
        for cell, path in ((BASE, "P"), *((c, "N") for c in CELLS[1:4])):
            b = Block()
            b.nets([1, -1] + [0] * 28, cell, path)
            self.assertEqual(b.failed(), ("go", []))
            b.set(2, "net", -1, cell, path)
            self.assertEqual(b.failed(), ("no_go", [("nonnegative_total", ev._label(cell), path)]))

    def test_leave_one_out_totals(self):
        b = Block()
        b.nets(range(30))  # sum 435
        cell = b.report()["directions"]["make_pm"]["cells"][1]
        self.assertEqual(cell["leave_one_sport_out"], {"american_football": str(280 * E18),
                         "basketball": str(300 * E18), "ice_hockey": str(290 * E18)})
        self.assertEqual(cell["leave_one_start_hour_out"], {"2026-12-19T17": str(225 * E18),
                                                            "2026-12-19T18": str(210 * E18)})
        self.assertEqual((cell["total"], cell["mean"]), (str(435 * E18), str(29 * E18 // 2)))

    def test_bootstrap_matches_a_plain_implementation(self):
        rng = Random(3)
        values = tuple(rng.randrange(-10**20, 10**20) for _ in range(7))
        means = []
        for draw in range(10_000):
            total = Fraction(0)
            for position in range(7):
                name = "hm1:held_out:" + str(draw) + ":" + str(position)
                total += values[int(hashlib.sha256(name.encode()).hexdigest(), 16) % 7]
            means.append(total / 7)
        means.sort()
        self.assertEqual(ev.interval("held_out", values), (means[499], means[9499]))
        self.assertNotEqual(ev.interval("held_out", values), ev.interval("development", values))

    def test_roster_refusals(self):
        def refuses(message, change):
            b = Block(3)
            b.games |= {g.event_id: g for g in roster(3, "held_out").values()}
            b.games["cut"] = ev.Game("cut", "s", datetime(2026, 12, 21, tzinfo=UTC), ev.EXCLUDED)
            change(b)
            with self.subTest(message), self.assertRaisesRegex(ProtocolError, message):
                b.report()

        def rename(name):
            def change(b):
                run = next(iter(b.runs.values()))
                run.manifest["event_id"] = name
            return change
        refuses("not in the split: other", rename("other"))
        refuses("excluded games: cut", rename("cut"))
        refuses("never pooled", rename("held_out-00"))
        refuses("1 missing results", lambda b: b.runs.pop(next(iter(b.runs))))
        refuses("duplicate results", lambda b: b.runs.update(again=next(iter(b.runs.values()))))
        refuses("more than one protocol", lambda b: next(iter(b.runs.values())).manifest.update(protocol_sha256="b" * 64))
        refuses("reconciliation", lambda b: [object.__setattr__(r, "reconciled", False) for r in b.runs.values()])

    def test_held_out_needs_the_lock(self):
        b = Block(block="held_out")
        with self.assertRaisesRegex(ProtocolError, "need the locked protocol"):
            b.report()
        with self.assertRaisesRegex(ProtocolError, "do not bind"):
            b.report(locked_protocol="b" * 64)
        got = b.report(locked_protocol=LOCK)
        self.assertEqual((got["block"], got["directions"]["make_pm"]["verdict"]), ("held_out", "go"))
        args = "--split x --block held_out --results x --protocol x --snapshots x".split()
        with self.assertRaisesRegex(ProtocolError, "need the locked"):
            ev.main(args)

    def test_protocol_document_must_cover_thresholds_and_split(self):
        b = Block(3)
        good = json.loads(PROTOCOL)
        with self.assertRaisesRegex(ProtocolError, "does not match the results"):
            b.report(protocol=PROTOCOL + b" ")
        for change, message in ((dict(thresholds_sha256="0" * 64), "these thresholds"),
                                (dict(split_sha256=None), "this split")):
            payload = encoded(good | change)
            for run in b.runs.values():
                run.manifest["protocol_sha256"] = hashlib.sha256(payload).hexdigest()
            with self.assertRaisesRegex(ProtocolError, message):
                b.report(protocol=payload)

    def test_thresholds_are_frozen(self):
        self.assertEqual(ev.THRESHOLDS.sha256, "682e74e747b95eac855a192a750f8e16c8c71849a0b2790ff683d0109d1657c5")
        with self.assertRaises(AttributeError):
            ev.THRESHOLDS.draws = 1

    def test_split_file(self):
        def game(name, start):
            return dict(bundle="b" + name, event=name, sport="s", start=start, parts=[], venues={}, first="", last="")
        value = dict(status="", rule="", cutoff="2026-12-20T12:00:00Z", index_sha256="",
                     development=[game("a", "2026-12-20T11:59:59Z")], held_out=[game("b", "2026-12-20T12:00:00Z")],
                     excluded_unfinished=[game("c", "2026-12-21T16:00:00Z")])

        def load(value, pin=None):
            payload = json.dumps(value).encode()
            with tempfile.NamedTemporaryFile() as f:
                f.write(payload)
                f.flush()
                return ev.load_split(f.name, *([] if pin else [hashlib.sha256(payload).hexdigest()]))
        self.assertEqual([g.block for g in load(value).values()], [*ev.BLOCKS, ev.EXCLUDED])
        with self.assertRaisesRegex(ProtocolError, "SHA-256"):
            load(value, pin=True)
        with self.assertRaisesRegex(ProtocolError, "cutoff"):
            load(value | dict(development=value["held_out"], held_out=value["development"]))
        with self.assertRaisesRegex(ProtocolError, "duplicate"):
            load(value | dict(excluded_unfinished=value["held_out"]))


class Driven:
    """One path driven through the real Ledger and Risk, recording §7 rows as a strategy would."""

    def __init__(self, path, space, log):
        self.path, self.log = path, log
        self.ledger, self.risk, self.control, self.quoting = Ledger(space), Risk(space), Ledger(space), Quoting()
        self.buy = space.leg(PM, (PM + "1", "outcome"), self.claim(space, PM + "1"))
        self.hedge = space.leg(KALSHI, (KALSHI, "complement"), self.claim(space, KALSHI, "complement"))

    @staticmethod
    def claim(space, instrument, side="outcome"):
        return next(c for _, book, c in space.legs if book == (instrument, side))

    def emit(self, t, kind, row):
        self.log.append([t, 0, self.path, "policy", kind, row])
        return len(self.log) - 1

    def fill(self, t, qty):
        leg = self.buy
        assert self.risk.entry(1, t - SECOND, leg, 4000, qty, PM_MAKER, "kalshi", 6100, KALSHI_TAKER) is None
        n = self.emit(t, "fill", dict(id=1, market=leg.market, book=list(leg.book), claim=leg.claim, price=4000,
                                      qty=qty, mode="at", trade=[5, 0, t], drop=[4, 1, t - 1], fee=0, flags=[],
                                      rested_ns=SECOND // 2, hedge_best=5400, hedge_last=5500, h0=5500, bid0=3900))
        self.log += marks(self.path, t, n)
        self.quoting.end("moneyline", "filled", rested_ns=SECOND // 2)
        for ledger in (self.ledger, self.control):
            ledger.order("moneyline")
            ledger.fill(n, t, 1, leg, 4000, qty, 0, 5500, 3900)
        self.risk.maker_fill(1, t, n, qty, 0)

    def ioc(self, t, id, stage, qty, limit, taken, h1):
        lots = self.ledger.allocate(self.buy, qty)
        assert self.risk.reduce(id, t, self.hedge, limit, lots, KALSHI_TAKER) is None
        self.ledger.attempt(id, stage, self.hedge, lots)
        due, filled = t + 100 * MS, sum(q for _, q, _ in taken)
        self.emit(t, "attempt", dict(id=id, lots=[lot for lot, _ in lots], stage=stage, book=list(self.hedge.book),
                                     qty=qty // 10**4, limit=limit, delay_ns=0, due_ns=due, reason="ok"))
        self.risk.result(id, due, taken)
        self.ledger.result(id, due, taken, h1)
        self.emit(due, "result", dict(id=id, filled=filled // 10**4, remaining=(qty - filled) // 10**4,
                                      h0=[5500] * len(lots), h1=h1, reason="ok" if filled == qty else "partial",
                                      taken=[[p, q // 10**4, f] for p, q, f in taken]))

    def close(self):
        for venue, log in self.risk.capital.items():
            for t, high, end in log:
                self.emit(t, "capital", dict(venue=venue, high=high, end=end))
        for row in quoting_bodies(self.quoting, self.risk):
            self.emit(END, "quoting", row)
        for mode, report in (("policy", self.ledger.close(self.risk)), ("unhedged", self.control.close())):
            for row in report["summaries"]:
                if mode == "unhedged" and row["family"] == "event":
                    row.update(peak_loss=0, peak_stress=0, peak_capital=[0, 0])
                self.log.append([END, 0, self.path, mode, "summary", summary_body(row, True)])


class PipelineTests(OutputCase):
    """Ledger and Risk through writer, reader, reconciliation and command line."""

    MARKETS = [(KALSHI, "moneyline_2way", "01"), (PM, "moneyline_2way", "01")]

    def setUp(self):
        super().setUp()
        self.snapshot = snapshot(self.MARKETS)
        self.rows = self.drive()

    def drive(self, active=True):
        """§8.3: N hedges 6 at .56 and 4 at .57; O retries the last 4 at .59."""
        keys, legs = outcome_legs(self.snapshot, "s")
        rows, m, t = [], 10**6, 10 * SECOND
        for name in PATHS:
            log = []
            path = Driven(name, Outcomes(keys, legs), log)
            if active and name != "P":
                path.fill(t, 10 * m)
                first = [(5600, 6 * m, 10 * CENT)]
                if name == "N":
                    path.ioc(t, 1, "primary", 10 * m, 5900, [*first, (5700, 4 * m, 8 * CENT)], 5600)
                else:
                    path.ioc(t, 1, "primary", 10 * m, 5900, first, 5600)
                    path.ioc(t + 200 * MS, 2, "retry", 4 * m, 6100, [(5900, 4 * m, 8 * CENT)], 5600)
            path.close()
            rows += log
        return self.number([*rows, *coverage()])

    @staticmethod
    def number(rows):
        """§7 order. Each path has one fill, so its lot is that path's fill row."""
        rows = sorted(rows, key=order)
        lots = {r[2]: n for n, r in enumerate(rows) if r[4] == "fill"}
        for r in rows:
            if r[4] == "attempt":
                r[5]["lots"] = [lots[r[2]]]
            elif r[4] == "mark":
                r[5]["fill"] = lots[r[2]]
        return rows

    def test_hand_example_reconciles(self):
        got = read_result(self.publish(self.rows, shape_id="s"), reconcile=reconciler(self.snapshot))
        self.assertTrue(got.reconciled)
        nets = {k[:2]: v["net"] for k, v in got.summaries.items() if k[2] == "event"}
        self.assertEqual(nets, {("P", "policy"): 0, ("P", "unhedged"): 0, ("N", "policy"): 18 * CENT,
                                ("N", "unhedged"): -4 * E18, ("O", "policy"): 10 * CENT, ("O", "unhedged"): -4 * E18})
        row = got.summaries["N", "policy", "event"]
        self.assertEqual([row[k] // CENT for k in ("spread", "adverse", "slippage", "hedge_fees")], [50, -10, -4, 18])
        self.assertEqual(max(row["peak_capital"]), max(h for *_, h, _ in got.capital()))

    def test_reconciler_catches_what_the_structure_cannot(self):
        def mutate(change, message, snap=None, **over):
            rows = deepcopy(self.rows)
            change(rows)
            root = self.publish(rows, **(dict(shape_id="s") | over))
            read_result(root)  # structurally valid
            with self.subTest(message), self.assertRaisesRegex(ProtocolError, message):
                read_result(root, reconcile=reconciler(snap or self.snapshot))

        def each(kind, path="N"):
            return lambda rows: [r[5] for r in rows if r[4] == kind and r[2] == path]

        def shift(rows):  # moves money between spread and adverse, leaving net alone
            for body in each("summary")(rows):
                if body["family"] in ("moneyline", "event") and body["paired"]:
                    body["spread"] += CENT
                    body["adverse"] -= CENT
        mutate(shift, "spread")
        mutate(lambda rows: each("result")(rows)[0].update(h1=5500), "adverse")
        mutate(lambda rows: [each("result")(rows)[0].update(h0=[5400]), each("fill")(rows)[0].update(h0=5400)],
               "spread")
        mutate(lambda rows: each("fill")(rows)[0].update(price=3900), "reconcile net")
        mutate(lambda rows: each("fill")(rows)[0].update(claim="other"), "claim is not in the snapshot")
        mutate(lambda rows: rows[-2][5].update(family="total"), "coverage family")
        mutate(lambda rows: [b.update(book=[KALSHI, "outcome"]) for b in each("attempt")(rows)],
               "hedge claim is not in the snapshot")
        mutate(lambda rows: [v.__setitem__(4, "2") for b in each("summary")(rows) if b["voids"] for v in b["voids"]],
               "void stress")
        mutate(lambda rows: None, "event binding", event_id="another")
        mutate(lambda rows: None, "not in the snapshot", shape_id="t")
        mutate(lambda rows: None, "not in the snapshot", snapshot([self.MARKETS[0], (PM, "moneyline_2way", "0")]))

    def test_command_line(self):
        for direction in DIRECTIONS:
            for scenario in SCENARIOS:
                for maker_ns, hedge_ns in CELLS:
                    base = (maker_ns, hedge_ns) == BASE
                    rows = self.rows if base and direction == "make_pm" else [
                        r for r in self.drive(active=False) if base or r[3] != "unhedged"]
                    self.publish(rows, shape_id="s", direction=direction, scenario=scenario, maker_ns=maker_ns,
                                 hedge_ns=hedge_ns, protocol_sha256=self.protocol(self.snapshot)[1])
        for name, value in (("places", {"game": "prepared"}), ("evidence", dict(version=1, events=[]))):
            (self.root / name).write_bytes(encoded(value))
        (self.root / "protocol").write_bytes(self.protocol(self.snapshot)[0])
        games = {"game": ev.Game("game", "s", datetime(2026, 12, 19, 17, tzinfo=UTC), "development")}
        args = ["--split", "split", "--block", "development", "--results", str(self.root), "--protocol",
                str(self.root / "protocol"), "--snapshots", str(self.root / "places"), "--evidence",
                str(self.root / "evidence")]
        outputs, loads = [], []

        def load(directory, *, expected_sha256):
            loads.append((directory, expected_sha256))
            return self.snapshot
        with patch.object(ev, "load_split", lambda path: games), patch.object(ev, "load_snapshot", load):
            for _ in range(2):
                with patch("sys.stdout", io.TextIOWrapper(io.BytesIO())) as out:
                    ev.main(args)
                    outputs.append(out.buffer.getvalue())
            (self.root / "1" / "maker.json").unlink()
            with self.assertRaisesRegex(ProtocolError, "1 missing results"):
                ev.main(args)
        self.assertEqual(outputs[0], outputs[1])
        self.assertEqual(loads, [("prepared", digest(self.snapshot))] * 2)  # once per game, by its pin
        got = json.loads(outputs[0])["directions"]
        self.assertEqual(got["make_pm"]["event_net"], {"game": str(18 * CENT)})
        self.assertEqual([c["total"] for c in got["make_pm"]["cells"][:3]], ["0", str(18 * CENT), str(10 * CENT)])
        self.assertEqual({d["verdict"] for d in got.values()}, {"insufficient"})
        peak = got["make_pm"]["cells"][1]
        self.assertEqual(peak["concurrent_block_capital"], peak["peak_event_capital"])  # one game

    @staticmethod
    def protocol(snap):
        payload = encoded(json.loads(PROTOCOL) | dict(snapshots={"game": digest(snap)}))
        return payload, hashlib.sha256(payload).hexdigest()


class FlagTests(unittest.TestCase):
    def test_flag_counts_the_whole_order_once(self):
        keys, legs = outcome_legs(snapshot(PipelineTests.MARKETS), "s")
        space = Outcomes(keys, legs)
        leg = Driven("N", space, []).buy

        def flagged(*steps):
            ledger = Ledger(space)
            for n, step in enumerate(steps):
                if step == "flag":
                    ledger.flag(1)
                else:
                    ledger.fill(n, n, step[0], leg, 4000, step[1], 0, None, None, flagged=len(step) > 2)
            rows = ledger.close()["summaries"]
            self.assertEqual(rows[0]["flagged"], rows[-1]["flagged"])
            return rows[-1]["flagged"]
        self.assertEqual(flagged((1, 3), (1, 4, "flag"), (1, 5), (2, 7)), 12)  # earlier and later partials
        self.assertEqual(flagged((1, 3), (1, 4), "flag", "flag"), 7)           # raised after the last fill
        self.assertEqual(flagged("flag", (1, 3), (2, 7)), 3)                   # raised before any fill
        self.assertEqual(flagged("flag"), 0)


if __name__ == "__main__":
    unittest.main()
