"""Passive V1 §10 through the sectioned stream decoder. All book sizes are atoms."""

from copy import deepcopy
from random import Random
import unittest
from unittest.mock import patch

from replay.economic_sdk.bounds import StateBudget
from replay.economic_sdk.passive import Cancel, PassiveEngine, PassiveSimulator, Place
from replay.economic_sdk.passive.flow import MS, PATHS, SECOND, WINDOW
from replay.economic_sdk.passive.path import Path
from replay.economic_sdk.retention import required
from replay.fees import FeeEngine, Resolver
from replay.fees.artifacts import source_from_bytes
from replay.fees.domain import (Asset, AssetAmount, AssetKind, Component, Fixed, InstrumentEconomics,
                                Multiplier, Product, Venue)
from replay.fees.schedules import Catalog, Kalshi, KalshiKind, Schedule, Scope
from replay.preparation import digest, encoded
from replay.strategy_sdk import PreparedInput
from replay.streams.protocol import Decoder, ProtocolError, books_sha256, freeze
from replay.tests.test_streams import fields, records

YES, NO = ("kalshi:A", "outcome"), ("kalshi:A", "complement")
A, B = ("polymarket:A", "outcome"), ("polymarket:B", "outcome")
END = 40 * SECOND
M = 10**6
E = 10**18


def native(book):
    return dict(instrument=book[0], orientation=book[1])


def bid(qty, *, price=4000, book=YES, at=0, id=1, expiry=None):
    return Place(at, id, book, "BUY", price, qty, expiry)


def fees(books, mode):
    source = source_from_bytes("https://example.invalid/test", 0, b"model")
    bindings, schedules = {}, []
    for i, book in enumerate(books):
        venue, instrument = book[0].split(":")
        quote = Asset(AssetKind.USD, "test", str(i) if mode == "separate" else "usd")
        outcome = Asset(AssetKind.OUTCOME, "test", str(i))
        econ = InstrumentEconomics(quote, outcome, AssetAmount(quote, Fixed(1, 0)), 18,
                                   2 if venue == "kalshi" else 6, 4)
        bindings[book] = econ
        # Even maker-free Kalshi needs the balance-rounding model.
        kind = KalshiKind.MAKER if mode == "maker" else KalshiKind.QUADRATIC
        model = Kalshi(kind, Multiplier(1, 0))
        scope = Scope(Venue(venue), Product.CLOB, instrument=instrument, orientation=book[1])
        schedules.append(Schedule(Component.PLATFORM, scope, econ, quote, 6, model, (source,),
                                  0, None, "test", "test", "test"))
    catalog = Catalog.build(tuple(schedules) if mode != "missing" else ())
    return FeeEngine(resolver=Resolver(catalog, reference_time=0)), bindings


class Tape:
    def __init__(self, commands, *, pm=False, bids=None, asks=None, lag=0, cancel=0,
                 delay=None, boundary=None, change=None, fee=None, grid=False, budget=None):
        self.pm = pm
        self.books = (A, B) if pm else (YES, NO)
        self.venue = "polymarket" if pm else "kalshi"
        self.name = self.venue + ":A"
        self.scale = "6" if pm else "2"
        plans = [dict(**native(k), venue=self.venue, lane=self.venue, price_scale="4",
                      quantity_scale=self.scale) for k in self.books]
        self.template = records()[0]
        initial = self.template["body"]
        config = dict(start_ns="0", end_ns=str(END), pins=initial["pins"], lower_bound="clip")
        shape = "a" * 64
        changes = [{"from": "1970-01-01T00:00:00Z", "taker_delay_ms": delay}]
        doc = dict(version=2, event_id="game", participants=["a", "b"],
                   markets=[dict(market_id=self.name, execution_terms=dict(changes=changes))],
                   spaces=[dict(space_shape_id=shape, scope="full_game", coverage="EXHAUSTIVE",
                                best_of=None, outcome_keys=["loss", "win"])],
                   claims=[dict(claim_id="x", outcome_keys=["win"])])
        members = [dict(market_id=self.name, books=list(map(native, self.books)))]
        masks = [dict(**native(k), market_id=self.name, claim_id="x", negated=bool(i),
                      space_shape_id=shape, status="MASKED", reason=None) for i, k in enumerate(self.books)]
        scopes = [dict(start_ns="0", end_ns=str(boundary or END), members=members, outcome_books=masks)]
        if change == "void":
            for row in masks:
                row.update(status="VOID_UNSUPPORTED", reason="cancelled", claim_id=None,
                           space_shape_id=None, negated=None)
        if boundary:
            second = deepcopy(scopes[0])
            second.update(start_ns=str(boundary), end_ns=str(END))
            if change == "depart":
                second.update(members=[], outcome_books=[])
            elif change == "flip":
                for row in second["outcome_books"]:
                    row["negated"] = not row["negated"]
            elif change == "conflict":
                second["outcome_books"][1]["negated"] = False
            scopes.append(second)
        snap = dict(version=3, config=config, plans=plans, scopes=scopes,
                    outcomes=dict(provider="universe", document=doc))
        with patch("replay.strategy_sdk.load_snapshot", return_value=freeze(snap)):
            prepared = PreparedInput(dict(version=1, snapshot_directory="test", snapshot_sha256=digest(snap)))
        initial.update(**config, plans=plans, **required(snap))
        self.decoder = Decoder("contract", "golden", initial, 65536, sections=PassiveSimulator.sections)
        latency = dict(place_ns=str(lag), cancel_ns=str(cancel))
        rule = dict(market=self.name, from_ns="0", bands=[["0", "10000", "10" if grid else "100"]],
                    step="1", min_qty="1", min_notional="0", source="assumed")
        rules = [rule]
        if grid:
            rules.append({**rule, "from_ns": str(5 * MS), "bands": [["0", "10000", "100"]]})
        policy = dict(version=1, markets=[self.name], latency=dict(kalshi=latency, polymarket=latency),
                      rules=rules)
        self.rows = []
        self.run = self.build(prepared, policy, commands, fee, budget)
        self.seq = self.risk = 0
        self.send("initial", initial)
        self.pin = initial["pins"][0]
        self.cut(0, window=True)
        self.anchor(0, {} if bids is None else bids, {4400: 1000} if asks is None else asks)

    def build(self, prepared, policy, commands, fee, budget):
        engine, econ = fees(self.books, fee) if fee else (None, {})
        return PassiveSimulator(prepared, policy, commands, self.rows.append, source_sha256="b"*64,
                                engine=engine, economics=econ, budget=budget)

    def send(self, kind, body):
        record = {**self.template, "sequence": str(self.seq), "kind": kind, "body": body}
        self.run(self.decoder.apply(fields(record)))
        self.seq += 1
        for order in getattr(self.run, "active", {}).values():
            p, n, o = order.queue.filled
            assert 0 <= p <= n <= o <= order.command.qty
            p, n, o = order.queue.ahead
            assert p >= n >= o >= 0

    def cut(self, t, decisions=None, events=(), *, window=False, omit=False):
        self.risk += 1
        if omit:
            return
        origin = (dict(kind="window", pin=self.pin, start_ns="0", end_ns=str(END)) if window
                  else dict(kind="group", pin=self.pin, visible_ns=str(t)))
        transitions = []
        for book, decision in (decisions or {}).items():
            revision = self.decoder.books[book].revision
            transitions.append(dict(key=native(book), previous_revision=str(revision),
                                    revision=str(revision+1), decision=decision, dependency=None))
        self.send("cut", dict(risk_sequence=str(self.risk), origin=origin,
                              book_transitions=transitions, market_events=events))

    def anchor(self, t, bids, asks):
        def snapshot(b, a):
            return dict(kind="snapshot", bids=sorted(b.items()), asks=sorted(a.items()))
        reflected = {10000-p: q for p, q in asks.items()}
        self.cut(t, {self.books[0]: snapshot(bids, asks if self.pm else {}),
                     self.books[1]: snapshot(reflected, {10000-p: q for p, q in bids.items()} if self.pm else {})})

    def gap(self, t):
        self.cut(t, {k: dict(kind="invalidation", reason=dict(kind="connection_closed")) for k in self.books})

    def observation(self, event, disposition):
        address = dict(lane=self.venue, canonical_seq=str(self.risk + 1))
        return dict(reference=dict(address=address), event=event, disposition=disposition)

    def level(self, t, qty, p=4000, *, ask=False, clock=0, mirror=True):
        decisions, events = {}, []
        for i, book in enumerate(self.books):
            if (not self.pm and i != ask) or (self.pm and i and not mirror):
                continue
            side = "ask" if ask ^ bool(i) else "bid"
            price = 10000-p if i else p
            old = dict(self.decoder.books[book].levels(side)).get(price, 0)
            kind = ("set" if qty else "delete") if self.pm else ("increase" if qty > old else "decrease")
            change = dict(kind=kind)
            if kind != "delete":
                change["value"] = dict(atoms=str(qty if self.pm else abs(qty-old)), scale=self.scale)
            op = dict(**native(book), side=side, price=dict(atoms=str(price), scale="4"), change=change)
            decisions[book] = dict(kind="operations", operations=[op])
            stamp = dict(event_ns=clock, event_kind="book_update" if self.pm else "exchange_event")
            delta = dict(kind="delta", value={**op, "venue_time": stamp})
            events.append(self.observation(dict(kind="book", value=delta), "applied"))
        self.cut(t, decisions, events)

    def trade(self, t, qty, p=4000, aggressor="ask", *, token=0, clock=0, disposition="observed"):
        stamp = dict(event_ns=clock, event_kind="trade_report" if self.pm else "exchange_event")
        value = dict(**native(self.books[token]), price=dict(atoms=str(p), scale="4"),
                     quantity=dict(atoms=str(qty), scale=self.scale), aggressor=aggressor, venue_time=stamp)
        self.cut(t, events=[self.observation(dict(kind="trade", value=value), disposition)])

    def hit(self, t, qty, remaining, p=4000, *, ask=False):
        self.trade(t, qty, p, "bid" if ask else "ask", clock=t)
        self.level(t, remaining, p, ask=ask, clock=t)

    def finish(self):
        self.send("terminal", dict(cuts=str(self.seq-1), risk_cuts=str(self.risk),
                                   books_sha256=books_sha256(self.decoder.books)))
        self.decoder.finish()
        return b"".join(encoded(row) + b"\n" for row in [self.run.manifest, *self.rows])

    def bodies(self, kind):
        return [row["body"] for row in self.rows if row["kind"] == kind]

    def fills(self):
        return [list(map(int, f["cumulative"])) for f in self.bodies("fill")]


class Shared(Tape):
    """The same tape on a PassiveEngine. ``commands`` builds the strategies from the run."""

    def build(self, prepared, policy, commands, fee, budget):
        run = PassiveEngine(prepared, policy["markets"], policy["rules"], commit=self.commit, budget=budget)
        self.quoters = commands(run)
        return run

    def commit(self, now, names):
        for quoter in self.quoters:
            quoter.commit(now, names)

    def finish(self):
        self.send("terminal", dict(cuts=str(self.seq-1), risk_cuts=str(self.risk),
                                   books_sha256=books_sha256(self.decoder.books)))


def lags(place, cancel):
    return {v: dict(place_ns=str(place), cancel_ns=str(cancel)) for v in ("kalshi", "polymarket")}


class Quoter:
    """Joins both displayed bids. Fills change what it does next, so paths diverge."""

    def __init__(self, run, label, variant, place, cancel, size, pause):
        self.run, self.size, self.pause = run, size, pause
        self.path = run.path(label, variant, lags(place, cancel), self.listen)
        self.log, self.working, self.wait = [], {}, 0

    def commit(self, now, names):
        market = self.run.markets[names[0]]
        for book in market.pair.keys:
            best = market.top(book)[0]
            if market.usable and best and book not in self.working and now >= self.wait:
                expiry = now + 2*SECOND if self.size % 2 else None
                self.working[book] = self.path.place(book, "BUY", best, self.size, expiry), False

    def listen(self, event):
        self.log.append(event)
        book = event.order.book
        identifier, sent = self.working[book]
        assert identifier == event.order.id
        if event.kind == "fill" and event.remaining:
            if not sent:
                self.path.cancel(identifier)
                self.working[book] = identifier, True
            self.wait = event.time + self.pause * event.qty
        elif event.kind != "rest":
            del self.working[book]
            self.run.timer(event.time + self.pause, 0, self.commit, event.time + self.pause, [book[0]])

    def result(self):
        return self.log, dict(self.path.coverage), self.path.incomplete


def wander(h, rng, steps):
    """Random adds, cancels, linked and split prints, on both sides, with short and long breaks."""
    bids, asks = {4000: 900, 3900: 700}, {4400: 900, 4500: 500}
    h.anchor(1, bids, asks)
    t = SECOND
    for _ in range(steps):
        t += rng.choice((MS, 40*MS, 150*MS, 400*MS))
        if t > END - 14*SECOND:
            break
        ask = rng.random() < .5
        levels = asks if ask else bids
        price = rng.choice((4400, 4500) if ask else (4000, 3900))
        size, roll = levels.get(price, 0), rng.random()
        if roll < .04:
            h.gap(t)
            t += rng.choice((SECOND, 11*SECOND)) if roll < .01 else 300*MS
            if roll > .02:
                bids.pop(4000, None)  # An adverse recovery for anyone who joined it.
                bids[3900] = 700
            h.anchor(t, bids, asks)
        elif roll < .4 or size < 2:
            levels[price] = size + rng.randint(1, 600)
            h.level(t, levels[price], price, ask=ask, clock=t)
        else:
            drop = rng.randint(1, size)
            levels[price] = size - drop or 1
            if roll > .55 and size - drop:
                gap = rng.choice((0, 1, 30*MS, WINDOW+1))
                h.trade(t, rng.randint(1, drop), price, "bid" if ask else "ask", clock=t)
                h.level(t+gap, levels[price], price, ask=ask, clock=t)
                t += gap
            elif size != levels[price]:
                h.level(t, levels[price], price, ask=ask, clock=t)


class PassiveTests(unittest.TestCase):
    def test_a_cancel_split_partial_dense_sparse_and_repeat(self):
        def run(sparse):
            h = Tape([bid(600)], bids={4000: 1000})
            h.level(1, 2000)
            h.level(2, 1000)
            h.cut(WINDOW+2, omit=sparse)
            h.cut(WINDOW+3, omit=sparse)
            h.hit(SECOND, 700, 300)
            h.level(SECOND+1, 1000)
            h.hit(2*SECOND, 500, 500)
            h.cut(3*SECOND, omit=sparse)
            result = h.finish()
            self.assertEqual(h.fills(), [[0, 200, 600], [200, 600, 600]])
            self.assertEqual(h.bodies("fill")[0]["before"], ["1000", "500", "0"])
            return result
        self.assertEqual(run(True), run(False))
        self.assertEqual(run(True), run(True))

    def test_b_empty_reform_and_fresh_join(self):
        for rejoin in (False, True):
            commands = [bid(300)] + ([Cancel(3, 2, 1), bid(300, at=4, id=3)] if rejoin else [])
            h = Tape(commands, bids={4000: 400})
            h.level(1, 0)
            h.level(2, 600)
            h.hit(SECOND, 300, 300)
            self.assertEqual(h.fills(), [] if rejoin else [[300]*3])
            if rejoin:
                self.assertEqual(h.run.active[3].queue.ahead, [300]*3)
            h.finish()

    def test_c_through_and_single_slot(self):
        h = Tape([bid(400, price=4100), bid(200, id=2, at=1), bid(200, id=3, at=4)],
                 lag=2, bids={4100: 300, 4000: 200})
        h.hit(5, 200, 0)
        h.hit(6, 100, 200, 4100)
        h.finish()
        self.assertEqual(h.fills(), [[200]*3, [300]*3])
        self.assertEqual(h.bodies("fill")[0]["mode"], "through")
        self.assertEqual(sum("occupied" in r["flags"] for r in h.bodies("order")), 2)

    def test_d_d2_k_caps_and_atom_floor(self):
        for start, depth, drop, trade, ahead, fill in [
            (8, 10, 7, 0, [3, 3, 1], [1, 1, 3]), (8, 10, 8, 3, [2, 2, 0], [2, 2, 4]),
            (3, 5, 2, 0, [3, 2, 1], [0, 1, 2]),
        ]:
            h = Tape([bid(4)], bids={4000: start})
            h.level(1, depth)
            h.level(2, depth-drop)
            if trade:
                h.trade(3, trade)
            self.assertEqual(h.run.active[1].queue.ahead, [start-trade]*3)
            h.cut(WINDOW+3)
            self.assertEqual(h.run.active[1].queue.ahead, ahead)
            self.assertEqual(h.fills(), [])
            if start == 8:
                h.level(SECOND, depth-drop+4)
            h.hit(2*SECOND, 4 if start == 8 else 3, depth-drop if start == 8 else 0)
            h.finish()
            self.assertEqual(h.fills(), [fill])

    def test_e_order_and_residual(self):
        for first in (True, False):
            h = Tape([bid(500)], bids={4000: 200})
            h.level(1, 1000)
            if first:
                h.level(2, 200)
            h.trade(3, 200)
            h.trade(4, 300)
            if not first:
                h.level(5, 200)
            h.trade(6, 300, disposition="duplicate")
            h.finish()
            self.assertEqual(h.fills(), [[300]*3])
            self.assertEqual([r["t_ns"] for r in h.rows if r["kind"] == "fill"], ["4" if first else "5"])
            s, = h.bodies("coverage")
            self.assertEqual((s["linked"], s["cancel_proxy"], s["skipped"]), ("500", "300", "1"))

    def test_f_cancel_or_expiry_splits_pair(self):
        for expire in (True, False):
            commands = ([bid(500, expiry=20*MS)] if expire else [bid(500), Cancel(12*MS, 2, 1)])
            h = Tape(commands, lag=10*MS, cancel=8*MS)
            h.level(11*MS, 800)
            h.trade(13*MS, 200)
            h.level(14*MS, 600)
            h.trade(19*MS, 300)
            h.level(20*MS, 300)
            h.finish()
            self.assertEqual(h.fills(), [[200]*3])
            self.assertEqual([r["possible"] for r in h.bodies("incident") if r["reason"] == "race"],
                             [["300"]*3])

    def test_f2_bounded_gap_counts_only_what_could_reach_us(self):
        # One contract raced or left unlinked behind 100,000 cannot have been ours.
        for race in (True, False):
            for ahead, missed in [(10**7, 0), (60, 40), (0, 100)]:
                h = Tape([bid(500), Cancel(3, 2, 1)] if race else [bid(500, expiry=SECOND)], bids={4000: ahead})
                h.level(1, ahead+1000)
                h.trade(2, 100)
                if race:
                    h.level(4, ahead+900)
                h.finish()
                self.assertFalse(h.fills())
                self.assertEqual([r["possible"] for r in h.bodies("incident")
                                  if r["reason"] == ("race" if race else "unlinked")],
                                 [[str(missed)]*3] if missed else [])
                self.assertEqual(h.bodies("portfolio")[0]["incomplete"], [False]*3)
                self.assertEqual(h.bodies("coverage")[0]["missed"], [str(missed)]*3)

    def test_g_cancel_replace_expire_and_cross(self):
        h = Tape([bid(300), Cancel(3*MS, 2, 1), bid(300, id=3, at=5*MS, expiry=9*MS)],
                 lag=2*MS, cancel=2*MS)
        h.level(3*MS, 500)
        h.hit(4*MS, 200, 300)
        h.hit(6*MS, 100, 200)
        h.hit(8*MS, 200, 0)
        h.finish()
        self.assertEqual(h.fills(), [[200]*3])
        self.assertEqual(h.bodies("order")[-1]["event"], ["expire"]*3)
        h = Tape([bid(300)], lag=2*MS)
        h.level(MS, 100, 4000, ask=True)
        h.finish()
        self.assertFalse(h.fills())
        self.assertIn("cross", h.bodies("order")[0]["flags"])

    def test_h_complement_routes_and_wrong_side(self):
        for pm in (False, True):
            for wrong in (False, True):
                q = M if pm else 100
                h = Tape([bid(3*q, book=A if pm else NO, price=4000 if pm else 6000)], pm=pm, asks={})
                h.level(1, 4*q, ask=not pm)
                h.trade(2, 2*q, 6000 if pm else 4000, "ask" if wrong else "bid", token=int(pm))
                h.level(3, 2*q, ask=not pm)
                h.finish()
                self.assertEqual(h.fills(), [] if wrong else [[2*q]*3])
                self.assertEqual(h.bodies("coverage")[0]["drops"], str(2*q))
        h = Tape([bid(3*M, book=A)], pm=True)
        h.level(1, 4*M)
        h.trade(2, 2*M)
        h.level(3, 2*M, mirror=False)
        h.finish()
        self.assertFalse(h.fills())
        self.assertIn("mirror", [r["reason"] for r in h.bodies("incident")])

    def test_i_link_window_and_intervening_join(self):
        for lag, join in [(WINDOW, 0), (WINDOW+1, 0), (WINDOW, 3)]:
            h = Tape([bid(400, at=join)])
            h.level(1, 600)
            h.level(2, 400)
            h.trade(2+lag, 200)
            h.finish()
            self.assertEqual(h.fills(), [[200]*3] if lag == WINDOW and not join else [])

    def test_j_short_long_missing_recovery(self):
        for duration, recovered, impute in [(5*SECOND, 3900, True), (5*SECOND, 4000, False),
                                              (10*SECOND, 3900, True), (10*SECOND+1, 3900, False),
                                              (None, None, False)]:
            h = Tape([bid(400, at=SECOND)])
            h.level(SECOND+1, 500)
            h.hit(2*SECOND, 100, 400)
            h.gap(3*SECOND)
            h.trade(4*SECOND, 200)
            if duration:
                h.anchor(3*SECOND+duration, {recovered: 400}, {4400: 100})
                h.hit(4*SECOND+duration, 200, 200, recovered)
            h.finish()
            self.assertEqual(h.fills(), [[100]*3] + ([[400]*3] if impute else []))
            portfolio, = h.bodies("portfolio")
            self.assertEqual(portfolio["incomplete"], [duration is None or duration > 10*SECOND]*3)
            self.assertEqual(portfolio["without_imputed"], [str(-4*E//10)]*3)
            self.assertEqual(h.bodies("coverage")[0]["imputed"], ["300" if impute else "0"]*3)
            self.assertTrue(any(r["reason"] == "break" and r["mid"] is None for r in h.bodies("mark")))
            if impute:
                self.assertIsNone(h.bodies("fill")[1]["trade"])
                self.assertEqual(portfolio["worst"], [str(-16*E//10)]*3)

    def test_j_inflight_pending_cancel_and_sell(self):
        for cmd, lag in [([bid(400)], 2), ([bid(400), Cancel(1, 2, 1)], 0),
                         ([Place(0, 1, YES, "SELL", 4400, 400, 3)], 0)]:
            h = Tape(cmd, lag=lag, cancel=2)
            h.gap(1 if lag else 2)
            h.anchor(5, {3900: 300}, {4500: 300})
            h.finish()
            self.assertEqual(h.fills(), [[400]*3])
            self.assertEqual(h.bodies("fill")[0]["mode"], "imputed")

    def test_l_scope_carry_or_censor(self):
        for change in (None, "flip", "depart", "conflict"):
            h = Tape([bid(600)], bids={4000: 100}, boundary=4, change=change)
            h.level(1, 700)
            h.trade(2, 500)
            h.level(3, 500)
            h.level(5, 100)
            h.finish()
            self.assertEqual(h.fills(), [[100]*3] if change else [[100]*3, [400]*3])
            if change:
                self.assertIn(["500"]*3, [r["possible"] for r in h.bodies("incident")])
                self.assertEqual(h.bodies("portfolio")[0]["cash"], [str(-4*E//10)]*3)
                self.assertEqual(h.bodies("coverage")[0]["censored_print"], "300")

    def test_m_delay_and_displayed_grid_exception(self):
        for delay in (0, 1000, None):
            h = Tape([bid(5*M, book=A)], pm=True, lag=10*MS, delay=delay)
            h.level(11*MS, 5*M)
            h.hit(20*MS, 2*M, 3*M)
            h.finish()
            self.assertEqual(h.fills(), [[2*M]*3])
            self.assertEqual(h.bodies("command")[0]["delay_ns"], None if delay is None else str(delay*MS))
            self.assertEqual([r["t_ns"] for r in h.rows if r["kind"] == "fill"], [str(20*MS)])
        for displayed in (True, False):
            h = Tape([bid(5*M, book=A, price=4010)], pm=True, lag=10*MS, grid=True,
                     bids={4010: M} if displayed else {})
            h.finish()
            self.assertEqual(h.bodies("order")[0]["event"], ["rest" if displayed else "reject"]*3)

    def test_marks_inventory_fees_and_stress(self):
        for sell, adverse, gross in [(False, 10, -6), (True, -10, 14)]:
            cmd = Place(0, 1, YES, "SELL", 4400, 200) if sell else bid(200)
            h = Tape([cmd], bids={4000: 100} if sell else {}, asks={} if sell else None, fee="zero")
            h.level(1, 200, cmd.price, ask=sell)
            h.hit(2, 200, 0, cmd.price, ask=sell)
            if sell:
                h.level(3, 0)
            h.level(4, 100, 3600)
            h.level(SECOND+2, 100, 3800, ask=True)
            h.finish()
            mark = h.bodies("mark")[1]
            self.assertEqual((mark["mid0"], mark["mid"]), ("8400", "7400"))
            for name, cents in [("spread", 4), ("adverse", adverse), ("gross", gross)]:
                self.assertEqual(mark[name], [str(cents*20000)]*3)
            self.assertEqual(mark["net"], [str(gross*200*E)]*3)
            pos = (-2 if sell else 2)*E
            leg, = [r for r in h.bodies("inventory") if r["book"] == list(YES)]
            self.assertEqual(leg["integral"], [str(pos*(END-2))]*3)
            self.assertEqual(leg["net_close"], [str(pos)]*3)
            if not sell:
                p, = h.bodies("portfolio")
                self.assertEqual(p["worst"], [str(-8*E//10)]*3)
                self.assertEqual(p["net_worst"], p["worst"])
                self.assertEqual(p["key"], ["loss"]*3)
        h = Tape([bid(200, expiry=1)])
        h.finish()
        p, = h.bodies("portfolio")
        self.assertEqual(p["max_loss"], ["0"]*3)
        self.assertEqual(p["max_stress"], [str(8*E//10)]*3)

    def test_complements_and_segregated_ledgers(self):
        for mode in ("zero", "separate"):
            h = Tape([bid(200), bid(200, price=5500, book=NO, id=2)], asks={}, fee=mode)
            h.level(1, 200)
            h.level(2, 200, 4500, ask=True)
            h.hit(3, 200, 0)
            h.hit(4, 200, 0, 4500, ask=True)
            h.finish()
            self.assertEqual(h.fills(), [[200]*3]*2)
            expected = [1] if mode == "zero" else [-8, -11]
            self.assertEqual([p["net_worst"] for p in h.bodies("portfolio")],
                             [[str(x*E//10)]*3 for x in expected])

    def test_fee_partition_carry_and_unknown(self):
        for mode, split, cost in [("maker", False, 81), ("maker", True, 82), ("missing", True, None)]:
            h = Tape([bid(200)], fee=mode, boundary=3)
            h.level(1, 200)
            if split:
                h.hit(2, 100, 100)
            h.hit(4, 100 if split else 200, 0)
            h.finish()
            self.assertEqual(h.fills(), ([[100]*3] if split else []) + [[200]*3])
            p, = h.bodies("portfolio")
            self.assertEqual(p["cash"], [str(-8*E//10)]*3)
            self.assertEqual(p["net_cash"], [str(-cost*E//100) if cost else None]*3)
            for r in h.bodies("fill"):
                for fee in r["fee"]:
                    if cost:
                        charges = sorted(int(item[2]) for item in fee["charges"])
                        self.assertEqual(charges, [x*10**14 for x in ([42, 58] if split else [16, 84])])
                    else:
                        self.assertEqual(fee["reason"], "unknown")

    def test_void_excluded_no_clocks_no_queue_credit_and_limits(self):
        h = Tape([bid(200)], change="void")
        h.finish()
        self.assertFalse(h.bodies("portfolio"))
        self.assertEqual(h.bodies("incident")[0]["reason"], "VOID_UNSUPPORTED")
        self.assertIn("UNSUPPORTED_SHAPE", h.bodies("order")[0]["flags"])
        h = Tape([bid(200)], bids={4000: 100})
        h.level(1, 0, clock=None)
        h.trade(2, 100, clock=None)
        h.level(SECOND, 100)
        h.hit(SECOND+1, 100, 0)
        h.finish()
        self.assertFalse(h.fills())
        s, = h.bodies("coverage")
        self.assertEqual((s["unclocked"], s["unmatched"], s["linked"]), ("100", "100", "100"))
        with self.assertRaisesRegex(ProtocolError, "state budget"):
            Tape([], budget=StateBudget(100))
        with self.assertRaisesRegex(ProtocolError, "passive tape"):
            Tape([bid(1), bid(2)]).finish()

    def test_invalid_command_does_not_silently_end_tape(self):
        with self.assertRaisesRegex(ProtocolError, "passive tape"):
            Tape([bid(1), None, Cancel(2, 2, 1)]).finish()

    def test_same_time_and_exclusive_end(self):
        h = Tape([bid(200, at=2)])
        h.level(1, 200)
        h.hit(2, 200, 0)
        h.level(3, 200)
        h.hit(END-WINDOW, 200, 0)
        h.finish()
        self.assertEqual(h.fills(), [[200]*3])
        self.assertEqual(h.bodies("fill")[0]["trade"][2], str(END-WINDOW))
        self.assertEqual([r["reason"] for r in h.bodies("mark")], ["end"]*4)
        self.assertFalse(h.bodies("incident"))

    def test_recovery_preserves_order_after_divergent_fills(self):
        h = Tape([bid(600)], bids={4000: 1000})
        h.level(1, 2000)
        h.level(2, 1000)
        h.hit(SECOND, 700, 300)
        h.gap(2*SECOND)
        h.anchor(3*SECOND, {3900: 200}, {4300: 100})
        h.finish()
        self.assertEqual(h.fills(), [[0, 200, 600], [600]*3])
        self.assertEqual(h.bodies("fill")[1]["qty"], ["600", "400", "0"])
        self.assertEqual(h.bodies("portfolio")[0]["incomplete"], [False]*3)

    def test_ambiguous_pm_print_does_not_double_spend(self):
        h = Tape([bid(3*M, book=A)], pm=True)
        h.level(1, M)
        h.trade(2, M)
        h.trade(3, M, 6000, "bid", token=1)
        h.level(4, 0)
        h.finish()
        self.assertEqual(h.fills(), [[M]*3])
        s, = h.bodies("coverage")
        self.assertEqual((s["ambiguous"], s["linked"], s["unmatched"]), ("1", str(M), str(M)))

    def test_true_fifo_against_random_mixed_drops(self):
        # Each public atom has a distinct birth ID. Trade from the front,
        # cancel arbitrary survivors. Our marker does not change public depth.
        rng = Random(407)
        for _ in range(60):
            initial = rng.randint(2, 80)
            atoms = list(range(initial))
            next_id = initial
            h = Tape([bid(10000)], bids={4000: initial})
            volume = removed = actual_fills = 0
            for step in range(20):
                t = (step+1)*SECOND
                add = rng.randint(1, 30)
                atoms.extend(range(next_id, next_id+add))
                next_id += add
                h.level(t, len(atoms))
                drop = rng.randint(1, len(atoms))
                traded = rng.randint(0, drop)
                actual_fills += sum(a >= initial for a in atoms[:traded])
                del atoms[:traded]
                for _ in range(drop-traded):
                    atoms.pop(rng.randrange(len(atoms)))
                volume += traded
                removed += drop
                if traded and step % 2:
                    h.trade(t+1, traded, clock=t)
                h.level(t+2, len(atoms), clock=t)
                if traded and not step % 2:
                    h.trade(t+3, traded, clock=t)
                h.cut(t+WINDOW+4)
                queue = h.run.active[1].queue
                self.assertGreaterEqual(queue.ahead[0], sum(a < initial for a in atoms))
                self.assertLessEqual(queue.ahead[0], len(atoms))
                self.assertLessEqual(queue.filled[0], actual_fills)
                self.assertLessEqual(queue.filled[2], volume)
                s = h.run.markets[h.name].stats
                self.assertEqual((s["prints"], s["linked"], s["drops"], s["cancel_proxy"]),
                                 (volume, volume, removed, removed-volume))
            h.finish()


class PathTests(unittest.TestCase):
    def test_shared_paths_equal_each_alone_and_repeat(self):
        rng = Random(17)
        settings = [(f"p{i}", variant, place, cancel, size, pause) for i, (variant, place, cancel, size, pause)
                    in enumerate((v, p, c, q, w) for v in PATHS for p, c, q, w in (
                        (0, 0, 300, MS), (100*MS, 250*MS, 401, SECOND), (MS, 0, 90, 0)))]

        def run(chosen, seed):
            h = Shared(lambda run: [Quoter(run, *s) for s in chosen], bids={})
            wander(h, Random(seed), 150)
            h.finish()
            return [q.result() for q in h.quoters]
        kinds, missed, results = set(), 0, []
        for _ in range(12):
            seed = rng.randrange(10**6)
            together = run(settings, seed)
            self.assertEqual(together, run(settings, seed))
            self.assertEqual(together, [run([s], seed)[0] for s in settings])
            self.assertEqual(together, run(settings[::-1], seed)[::-1])
            for log, coverage, _ in together:
                kinds.update(e.mode or e.kind for e in log)
                missed += sum(c["missed"][0] for c in coverage.values())
            results.extend(str(log) for log, *_ in together)
        self.assertLessEqual({"rest", "cancel", "expire", "censor", "at", "through", "imputed"}, kinds)
        self.assertTrue(missed)
        self.assertGreater(len(set(results)), 60)  # They really do diverge.

    def test_single_variant_paths_match_the_frozen_triple(self):
        commands = [bid(400, at=k*4*SECOND+SECOND//2, id=k+1, expiry=(k+1)*4*SECOND) for k in range(9)]
        for seed in range(20):
            frozen = Tape(commands)
            wander(frozen, Random(seed), 150)
            frozen.finish()
            logs = [[] for _ in PATHS]

            def quoters(run):
                for name, log in zip(PATHS, logs):
                    path = run.path(name, name, lags(0, 0), log.append)
                    for c in commands:
                        run.timer(c.time, 0, path.place, c.book, c.side, c.price, c.qty, c.expiry_ns)
                return ()
            h = Shared(quoters)
            wander(h, Random(seed), 150)
            h.finish()
            fills = [(r["t_ns"], r["body"]) for r in frozen.rows if r["kind"] == "fill"]
            coverage, = frozen.bodies("coverage")
            for i, log in enumerate(logs):
                self.assertEqual([(str(e.time), str(e.order.id), str(e.qty), e.mode) for e in log if e.kind == "fill"],
                                 [(t, f["id"], f["qty"][i], f["mode"]) for t, f in fills if f["qty"][i] != "0"])
                stats = h.run.paths[PATHS[i]].coverage[h.name]
                for name in ("filled", "imputed", "missed", "flagged_orders", "flagged_qty"):
                    self.assertEqual(str(stats[name][0]), coverage[name][i])

    def test_same_time_phases_and_zero_lag(self):
        seen = []

        def quoters(run):
            def listen(event):
                seen.append((event.kind, event.order.id, event.qty, event.mid, event.trade, event.drop))
                if event.kind == "fill":
                    path.cancel(event.order.id)  # Waits for the decision phase, so the next slice fills.
            path = run.path("x", "neutral", lags(0, 0), listen)
            run.timer(3, 1, seen.append, "late")
            run.timer(3, 0, lambda: seen.append(path.place(YES, "BUY", 4000, 200)))
            run.timer(3, 0, seen.append, "early")
            run.timer(END, 0, seen.append, "never")
            return ()
        h = Shared(quoters)
        h.commit = None
        h.run.commit = lambda now, names: seen.append((now, names)) if now else None
        h.level(3, 200)
        h.level(4, 300)
        for _ in range(2):
            h.trade(5, 250 if len(seen) < 9 else 10, clock=5)
            h.level(5, 50 if h.decoder.books[YES].best_bid()[1] == 300 else 40, clock=5)
        h.finish()
        self.assertEqual(seen[:5], [1, ("rest", 1, 200, None, None, None), "early", "late", (3, [h.name])])
        self.assertEqual([x[:4] for x in seen[6:]], [("fill", 1, 50, 8400), ("fill", 1, 10, 8400),
                                                   ("cancel", 1, 140, None), (5, [h.name])])

    def test_public_views_and_command_checks(self):
        for pm in (False, True):
            h = Shared(lambda run: [run.path("x", "neutral", lags(0, 0), None)] and (), pm=pm,
                       bids={4000: 7, 3900: 8}, asks={4400: 9, 4500: 6})
            market, (yes, no) = h.run.markets[h.name], h.books
            self.assertEqual((market.top(yes), market.top(no)), ((4000, 4400), (5600, 6000)))
            self.assertEqual(market.ladder(yes, "ask"), [(4400, 9), (4500, 6)])
            self.assertEqual(market.ladder(no, "bid", 1), [(5600, 9)])
            self.assertEqual(market.ladder(no, "ask"), [(6000, 7), (6100, 8)])
            h.level(5, 0, 4000)
            self.assertEqual(market.ladder(yes, "bid", 5), [(3900, 8)])
            self.assertEqual(h.run.updated[h.venue], 5)
            h.gap(6)
            self.assertEqual((market.usable, h.run.updated[h.venue]), (False, 5))
            path = h.run.paths["x"]
            for bad in (lambda: path.cancel(1), lambda: path.place(yes, "BUY", 0, 1),
                        lambda: h.run.path("y", "neutral", lags(0, 0), None), lambda: h.run.timer(1, 0, print)):
                with self.assertRaises(ProtocolError):
                    bad()

    def test_public_events_touch_only_paths_they_can_reach(self):
        def quoters(run):
            for i in range(60):
                path = run.path(str(i), PATHS[i % 3], lags(0, 0), None)
                run.timer(1, 0, path.place, YES, "BUY", 4000 if i == 7 else 3900, 300)
            return ()
        h = Shared(quoters, bids={4000: 100, 3900: 100})
        h.level(2, 500)
        touched = []
        service = Path.service
        with patch.object(Path, "service", lambda path, *a: (touched.append(path.label), service(path, *a))):
            h.hit(3, 200, 300)
        self.assertEqual(touched, ["7"])
        self.assertEqual({k for k, p in h.run.paths.items() if p.coverage}, {"7"})
        h.finish()
