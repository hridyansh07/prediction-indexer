"""Hedged maker spec §4, §5 and hand checks 3-5. Expected numbers are worked by hand."""

from copy import deepcopy
from random import Random
import unittest

from replay.strategies.hedged_maker import risk as r
from replay.strategies.hedged_maker.accounting import Ledger, reconcile, share
from replay.strategies.hedged_maker.risk import (KALSHI_MAKER, KALSHI_TAKER, PM_MAKER, PM_TAKER,
                                                 FeeBound, Outcomes, Risk, concurrent_peak)
from replay.streams.protocol import ProtocolError

Q, C, S = 10**6, 10**16, 10**9  # one contract, one cent, one second
KEYS = ("a", "b", "c", "d")


def rows():
    """Three families on two venues; every claim has its complement on the other."""
    result = []
    for family, wins in (("moneyline", "ab"), ("spread", "a"), ("total", "bd")):
        for venue in r.VENUES:
            market = f"{venue}:{family}"
            for claim, keys in (("X", wins), ("Y", "".join(k for k in KEYS if k not in wins))):
                result.append((venue, market, (market, claim), claim, family, frozenset(keys)))
    return result


def outcomes():
    return Outcomes(KEYS, rows())


def leg(space, venue, claim, family="moneyline"):
    market = f"{venue}:{family}"
    return space.leg(market, (market, claim), claim)


class Path:
    """Drives both components together and records the raw rows for ``reconcile``."""

    def __init__(self):
        self.space = outcomes()
        self.risk, self.ledger = Risk(self.space), Ledger(self.space)
        self.fills, self.attempts, self.ids = [], [], 0

    def rest(self, id, now, own, price, qty, cap=6000):
        maker, taker = ((PM_MAKER, KALSHI_TAKER) if own.venue == "polymarket"
                        else (KALSHI_MAKER, PM_TAKER))
        other = "kalshi" if own.venue == "polymarket" else "polymarket"
        blocked = self.risk.entry(id, now, own, price, qty, maker, other, cap, taker)
        if blocked is None:
            self.ledger.order(own.family)
        return blocked

    def fill(self, order, now, qty, h0, bid0=None, fee=0, imputed=False):
        rest, self.ids = self.risk.rests[order], self.ids + 1
        self.ledger.fill(self.ids, now, order, rest.leg, rest.price, qty, fee, h0, bid0, imputed)
        self.fills.append(dict(id=self.ids, leg=rest.leg.id, price=rest.price, qty=qty, fee=fee,
                               h0=h0, bid0=bid0, imputed=imputed))
        self.risk.maker_fill(order, now, self.ids, qty, fee)
        return self.ids

    def send(self, now, target, own, qty, limit, stage="primary"):
        lots, id = self.ledger.allocate(own, qty), len(self.attempts)
        bound = KALSHI_TAKER if target.venue == "kalshi" else PM_TAKER
        if self.risk.reduce(id, now, target, limit, lots, bound):
            return None
        self.ledger.attempt(id, stage, target, lots)
        self.attempts.append(dict(leg=target.id, side="SELL" if target is own else "BUY",
                                  lots=lots, taken=None, h1=None))
        return id

    def arrive(self, id, now, taken, h1):
        self.risk.result(id, now, taken)
        self.ledger.result(id, now, taken, h1)
        self.attempts[id].update(taken=taken, h1=h1)

    def close(self):
        report = self.ledger.close(self.risk)
        reconcile(KEYS, rows(), self.fills, self.attempts, report)
        wire = dict(summaries=report["summaries"])
        reconcile(KEYS, rows(), self.fills, self.attempts, wire, digests=False)
        return report

    def event(self):
        return self.close()["summaries"][-1]


class HandChecks(unittest.TestCase):
    def setUp(self):
        self.p = Path()
        self.x = leg(self.p.space, "polymarket", "X")
        self.y = leg(self.p.space, "kalshi", "Y")
        self.assertIsNone(self.p.rest("m", 0, self.x, 4000, 10 * Q, cap=6100))

    def cents(self, row, **want):
        for name, value in want.items():
            self.assertEqual(row[name], value * C, name)

    def test_spec_hedge(self):
        self.p.fill("m", S, 10 * Q, 5500)
        a = self.p.send(S, self.y, self.x, 10 * Q, 5900)
        # Kalshi: .07·6·.56·.44 = .1035 -> .11 and .07·4·.57·.43 = .0686 -> .07
        self.p.arrive(a, 2 * S, [(5600, 6 * Q, 11 * C), (5700, 4 * Q, 7 * C)], 5600)
        row = self.p.event()
        self.cents(row, spread=50, adverse=-10, slippage=-4, hedge_fees=18, maker_fees=0,
                   unattributed=0, residual_floor=0, net=18, without_imputed=18)
        self.assertEqual((row["paired"], row["on_time"], row["held"]), (10 * Q, 10 * Q, 0))

    def test_spec_retry(self):
        self.p.fill("m", S, 10 * Q, 5500)
        a = self.p.send(S, self.y, self.x, 10 * Q, 5900)
        self.p.arrive(a, S + 1, [(5600, 6 * Q, 11 * C)], 5600)
        b = self.p.send(S + 2, self.y, self.x, 4 * Q, 6100, "retry")
        self.p.arrive(b, S + 3, [(5900, 4 * Q, 7 * C)], 5900)
        # 6(.55-.56) + 4(.55-.59) = -.22; 10 - 4 - 3.36 - 2.36 - .18 = .10
        self.cents(self.p.event(), spread=50, adverse=-22, slippage=0, hedge_fees=18, net=10)

    def test_local_sale_marks(self):
        own = self.x
        self.p.fill("m", S, 10 * Q, 5500, bid0=3900)
        a = self.p.send(S, own, own, 10 * Q, 3500, "final")
        # Proceeds 6(.38) + 4(.37) = 3.76 against 4.00: -.10 spread, -.10 adverse, -.04 slip.
        self.p.arrive(a, 3 * S, [(3800, 6 * Q, 2 * C), (3700, 4 * Q, C)], 3800)
        row = self.p.event()
        self.cents(row, spread=-10, adverse=-10, slippage=-4, exit_fees=3, hedge_fees=0, net=-27)
        self.assertEqual((row["exited"], row["on_time"]), (10 * Q, 0))
        self.assertEqual(self.p.risk.used, {"kalshi": 0, "polymarket": 27 * C})

    def test_missing_origin(self):
        self.p.fill("m", S, 10 * Q, None)
        a = self.p.send(S, self.y, self.x, 10 * Q, 5900)
        self.p.arrive(a, 2 * S, [(5600, 6 * Q, 11 * C), (5700, 4 * Q, 7 * C)], 5600)
        # All of 10 - 4 - 5.64 = .36 is unattributed.
        self.cents(self.p.event(), spread=0, adverse=0, slippage=0, unattributed=36, net=18)

    def test_residual_floor_once_per_event(self):
        z = leg(self.p.space, "polymarket", "Y", "spread")  # wins b, c, d
        self.p.rest("n", 0, z, 7000, 5 * Q)
        self.p.fill("m", S, 10 * Q, 5500)
        self.p.fill("n", S, 5 * Q, 2500)
        report = self.p.close()
        # Payouts a 10, b 15, c 5, d 5 less 4.00 and 3.50: first minimum is c, at -2.50.
        family = {x["family"]: x["residual_floor"] for x in report["summaries"]}
        self.assertEqual(report["key"], "c")
        self.assertEqual(family, dict(moneyline=-400 * C, spread=150 * C, total=0, event=-250 * C))
        self.assertEqual(report["summaries"][-1]["held"], 15 * Q)

    def test_imputed_exclusion_shares_fee(self):
        self.p.fill("m", S, 3 * Q, 5500)
        self.p.fill("m", S, 7 * Q, 5500, imputed=True)
        a = self.p.send(S, self.y, self.x, 10 * Q, 5900)
        self.p.arrive(a, 2 * S, [(5600, 6 * Q, 11 * C), (5700, 4 * Q, 7 * C)], 5600)
        row = self.p.event()
        # Kept lot: 3(.60 - .56) = .12, less 3/10 of the .18 fee = .054.
        self.assertEqual(row["without_imputed"], 66 * C // 10)
        self.assertEqual((row["net"], row["imputed"]), (18 * C, 7 * Q))

    def test_nine_voids(self):
        self.p.fill("m", S, 10 * Q, 5500)
        a = self.p.send(S, self.y, self.x, 10 * Q, 5900)
        self.p.arrive(a, 2 * S, [(5600, 6 * Q, 11 * C), (5700, 4 * Q, 7 * C)], 5600)
        # Cash is -4 - 5.64 - .18 = -9.82. PM wins a, b; Kalshi wins c, d.
        want = [("normal", "normal", 18, 18, "a", 0),
                ("normal", "refund", -582, 418, "a", -600),
                ("normal", "half", -482, 518, "a", -500),
                ("refund", "normal", -418, 582, "c", -436),
                ("refund", "refund", -18, -18, "a", -36),
                ("refund", "half", 82, 82, "a", 64),
                ("half", "normal", -482, 518, "c", -500),
                ("half", "refund", -82, -82, "a", -100),
                ("half", "half", 18, 18, "a", 0)]
        self.assertEqual(self.p.event()["voids"],
                         [[k, m, lo * C, hi * C, key, d * C] for k, m, lo, hi, key, d in want])

    def test_unknown_nulls_net_and_keeps_reservation(self):
        self.p.fill("m", S, 10 * Q, 5500)
        a = self.p.send(S, self.y, self.x, 10 * Q, 5900)
        used = dict(self.p.risk.used)
        self.assertIsNone(self.p.event()["net"])  # pending alone is already unknown
        self.p.ledger.unknown("moneyline", a)
        with self.assertRaises(ProtocolError):
            self.p.ledger.result(a, 2 * S, [], None)
        row = self.p.event()
        self.assertEqual((row["net"], row["conditional"], row["pending"], row["held"]),
                         (None, -400 * C, 10 * Q, 0))
        self.assertTrue(row["incomplete"])
        self.assertEqual(self.p.risk.used, used)


class Timing(unittest.TestCase):
    def test_exactly_one_percent_at_five_seconds(self):
        for tail, passes in ((Q // 10, True), (Q // 10 + 1, False)):
            p = Path()
            x, y = leg(p.space, "polymarket", "X"), leg(p.space, "kalshi", "Y")
            p.rest("m", 0, x, 4000, 10 * Q)
            p.fill("m", 0, 10 * Q, 5500)
            a, b = p.send(0, y, x, 10 * Q - tail, 5900), p.send(0, y, x, tail, 5900)
            p.arrive(a, 5 * S, [(5500, 10 * Q - tail, 0)], 5500)  # due arrivals come first
            p.arrive(b, 5 * S + 1, [(5500, tail, 0)], 5500)
            row = p.event()
            self.assertEqual((row["late5"], row["raw5"], row["late30"]), (tail, tail, 0))
            self.assertEqual(100 * row["late5"] <= row["filled"], passes)

    def test_on_time_is_raw_and_restart_moves_only_the_adjusted_clock(self):
        p = Path()
        x, y = leg(p.space, "polymarket", "X"), leg(p.space, "kalshi", "Y")
        p.rest("m", 0, x, 4000, 10 * Q)
        lot = p.fill("m", 0, 10 * Q, 5500)
        a = p.send(0, y, x, 4 * Q, 5900)
        p.arrive(a, 2 * S, [(5500, 4 * Q, 0)], 5500)
        p.risk.rearm(lot, None)
        self.assertIsNone(p.risk.next_ns())
        p.ledger.restart([lot], 3 * S, 9 * S)
        p.risk.rearm(lot, 14 * S)
        p.risk.advance(13 * S)
        self.assertTrue(p.risk.lots[lot].fresh)
        b = p.send(9 * S, y, x, 5 * Q, 5900)
        p.arrive(b, 14 * S, [(5500, 5 * Q, 0)], 5500)
        row = p.event()  # one contract never resolves: late at every horizon
        self.assertEqual((row["on_time"], row["late5"], row["raw5"], row["late30"], row["raw30"]),
                         (4 * Q, Q, 6 * Q, Q, Q))
        self.assertEqual((row["restarts"], row["excluded_ns"]), (1, 9 * S))

    def test_restart_cannot_erase_lateness(self):
        p = Path()
        x, y = leg(p.space, "polymarket", "X"), leg(p.space, "kalshi", "Y")
        p.rest("m", 0, x, 4000, Q * 5)
        lot = p.fill("m", 0, 5 * Q, 5500)
        p.ledger.restart([lot], 6 * S, 7 * S)
        p.arrive(p.send(7 * S, y, x, 5 * Q, 5900), 8 * S, [(5500, 5 * Q, 0)], 5500)
        self.assertEqual((p.event()["late5"], p.event()["late30"]), (5 * Q, 0))


class Limits(unittest.TestCase):
    def setUp(self):
        self.p = Path()
        self.x = leg(self.p.space, "polymarket", "X")
        self.y = leg(self.p.space, "kalshi", "Y")

    def test_fee_bounds(self):
        self.assertEqual(KALSHI_MAKER.of(10 * Q), 14375 * 10**13)  # .04375 + .10
        self.assertEqual(KALSHI_MAKER.of(Q // 2), 4375 * 10**12 // 2 + C)  # count rounds up
        self.assertEqual(PM_TAKER.of(10 * Q, 20), 1252 * 10**14)  # .125 + 20 levels
        self.assertEqual((PM_MAKER.of(10 * Q), KALSHI_TAKER.of(0)), (0, 0))

    def test_quantity_and_cancel_request(self):
        p, x = self.p, self.x
        self.assertEqual(p.rest("big", 0, x, 1000, 10 * Q + 1), "quantity")
        self.assertIsNone(p.rest("a", 0, x, 1000, 10 * Q))
        self.assertIsNone(p.rest("b", 0, x, 1000, 10 * Q))
        self.assertEqual(p.rest("c", 0, x, 1000, 1), "quantity")
        before = dict(p.risk.used), p.risk.stress(), p.risk.event_qty
        p.risk.request_cancel("a")
        self.assertEqual((dict(p.risk.used), p.risk.stress(), p.risk.event_qty), before)
        self.assertEqual(p.rest("c", 1, x, 1000, 1), "quantity")
        for family in ("spread", "total"):  # fills the event's forty
            self.assertIsNone(p.rest(family, 1, leg(p.space, "polymarket", "X", family), 1000, 10 * Q))
        other = leg(p.space, "polymarket", "X", "total")
        self.assertEqual(p.rest("d", 1, other, 1000, 1), "quantity")
        p.risk.terminate("a", 2)
        self.assertIsNone(p.rest("c", 2, x, 1000, 10 * Q))
        self.assertEqual(p.risk.blocks["moneyline"]["quantity"], 3)
        self.assertEqual(p.risk.events, [])

    def test_ioc_gives_no_quantity_relief_until_filled(self):
        p = self.p
        for id in "ab":
            p.rest(id, 0, self.x, 4000, 10 * Q)
            p.fill(id, 0, 10 * Q, 5500)
        a = p.send(0, self.y, self.x, 20 * Q, 5900)
        self.assertEqual(p.rest("c", 0, self.x, 4000, 5 * Q), "quantity")
        p.arrive(a, 1, [(5500, 5 * Q, 0)], 5500)
        self.assertIsNone(p.rest("c", 1, self.x, 4000, 5 * Q))

    def test_fresh_loss_pauses_and_locked_loss_stops(self):
        p = self.p
        for id in "ab":
            self.assertIsNone(p.rest(id, 0, self.x, 8000, 10 * Q, cap=2400))
        for id in "ab":
            p.fill(id, 0, 10 * Q, 1500, bid0=7900)
        self.assertEqual((p.risk.loss(), p.risk.locked_loss()), (16 * r.MONEY, 0))
        self.assertEqual(p.risk.halted(), "loss")
        self.assertIsNone(p.risk.stopped)
        a = p.send(1, self.y, self.x, 5 * Q, 2400)  # a hedge while paused
        p.arrive(a, 2, [(1500, 5 * Q, 0)], 1500)  # 12.00 + .75 less 5 payout: worst is now 11.75
        self.assertIsNone(p.risk.halted())
        q = Path()
        x = leg(q.space, "polymarket", "X")
        for id in "ab":
            q.rest(id, 0, x, 8000, 10 * Q, cap=2400)
            q.fill(id, 0, 10 * Q, 1500, bid0=7900)
        self.assertEqual(q.risk.next_ns(), 5 * S)
        q.risk.advance(5 * S - 1)
        self.assertIsNone(q.risk.stopped)
        q.risk.advance(5 * S)
        self.assertEqual(q.risk.stopped, "loss")
        self.assertEqual(q.risk.events, [dict(kind="stop", t_ns=5 * S, market=None, lot=None,
                                              reason="loss", observed=16 * r.MONEY,
                                              limit=15 * r.MONEY)])
        self.assertEqual(q.rest("c", 5 * S, x, 1000, Q), "stop")
        b = q.send(5 * S, x, x, 20 * Q, 1, "flatten")  # risk reduction continues
        q.arrive(b, 5 * S, [(7900, 20 * Q, 0)], 7900)
        self.assertEqual(q.risk.halted(), "stop")  # latched for the event
        self.assertEqual(q.event()["conditional"], -20 * C)  # 20 sold a cent lower

    def test_pending_orders_never_offset_risk(self):
        # X costs 4.00 if it loses and Y 5.50; a win of either is not credited.
        p, y = self.p, leg(self.p.space, "polymarket", "Y")
        p.rest("x", 0, self.x, 4000, 10 * Q)
        p.rest("y", 0, y, 5500, 10 * Q, cap=4400)
        self.assertEqual(p.risk.stress(), 55 * r.MONEY // 10)

    def test_stress_matches_the_spec_formula(self):
        rng, bound = Random(5), FeeBound()
        for _ in range(200):
            p = Path()
            legs = [x for x in p.space.legs.values() if x.venue == "polymarket"]
            for n in range(6):
                p.risk.entry(n, 0, rng.choice(legs), rng.randint(1, 60) * 100, rng.randint(1, 5) * Q,
                             bound, "kalshi", 9000, bound)
            for n in list(p.risk.rests):
                if rng.random() < .5:
                    rest = p.risk.rests[n]
                    p.risk.maker_fill(n, 1, n, rng.randint(1, rest.qty // Q) * Q, 0)
            for n in list(p.risk.lots):
                lot = p.risk.lots[n]
                if rng.random() < .7:
                    target = lot.leg if rng.random() < .5 else leg(
                        p.space, "kalshi", "Y" if lot.leg.claim == "X" else "X", lot.leg.family)
                    p.risk.reduce(n, 2, target, rng.randint(1, 60) * 100, [(n, lot.qty)], bound)
            worst = 0
            for key in KEYS:
                pays = lambda x: key in next(row[5] for row in rows() if row[1:4] == x.id)
                value = sum(x.qty * (10**4 * pays(x.leg) - x.price) for x in p.risk.lots.values())
                value -= sum(x.qty * max(x.price - 10**4 * pays(x.leg), 0) for x in p.risk.rests.values())
                for x in p.risk.flights.values():
                    gap = x.limit - 10**4 * pays(x.leg)
                    value -= x.qty * max(gap if x.side == "BUY" else -gap, 0)
                worst = max(worst, -value)
            self.assertEqual(p.risk.stress(), worst * r.CASH)

    def test_stress_block_is_not_a_breach(self):
        p = self.p  # .90 on three families, all losing in c: 9 + 9 + 9, then 4 more
        c_loses = [self.x, leg(p.space, "polymarket", "X", "spread"),
                   leg(p.space, "polymarket", "X", "total")]
        for n, own in enumerate(c_loses):
            self.assertIsNone(p.rest(n, 0, own, 9000, 10 * Q, cap=1400))
        self.assertEqual(p.risk.stress(), 27 * r.MONEY)
        self.assertEqual(p.rest(9, 0, self.x, 9000, 4 * Q, cap=1400), "loss")
        self.assertEqual(p.risk.stress(), 27 * r.MONEY)
        self.assertEqual((p.risk.events, p.risk.peak_loss, p.risk.peak_stress),
                         ([], 0, 27 * r.MONEY))

    def test_fill_past_a_limit_is_kept_and_recorded_once(self):
        p = self.p
        p.rest("a", 0, self.x, 9000, 10 * Q, cap=1400)
        p.fill("a", 1, 4 * Q, 1000, fee=27 * r.MONEY)  # absurd fee overrun
        # Filled 3.60 + 27 and 5.40 still resting: stressed 36.
        self.assertEqual(p.risk.events[0]["kind"], "breach")
        self.assertEqual((p.risk.events[0]["reason"], p.risk.events[0]["observed"]),
                         ("loss", 36 * r.MONEY))
        p.fill("a", 2, 6 * Q, 1000)
        self.assertEqual([e["kind"] for e in p.risk.events], ["breach", "stop"])
        self.assertEqual((p.risk.overruns["moneyline"], p.event()["filled"]), (1, 10 * Q))

    def test_capital_and_hold_transfer(self):
        p, bound = self.p, FeeBound()
        self.assertIsNone(p.risk.entry("m", 0, self.x, 4000, 3, bound, "kalshi", 6001, bound))
        self.assertEqual(p.risk.used, {"polymarket": 3 * 4000 * r.CASH, "kalshi": 3 * 6001 * r.CASH})
        p.risk.rests["m"].hold = 100  # make division inexact: lot 34, order 66
        p.risk.maker_fill("m", 1, 1, 1, 0)
        self.assertEqual((p.risk.lots[1].hold, p.risk.rests["m"].hold), (34, 66))
        q = Risk(p.space)
        q.used["kalshi"] = r.CAPITAL - 6 * r.MONEY
        self.assertEqual(q.entry("m", 0, self.x, 4000, 10 * Q, bound, "kalshi", 6001, bound), "capital")
        self.assertIsNone(q.entry("m", 0, self.x, 4000, 10 * Q, bound, "kalshi", 6000, bound))
        self.assertEqual(q.used["kalshi"], r.CAPITAL)

    def test_hold_is_replaced_not_doubled(self):
        p, free = self.p, FeeBound()
        p.risk.entry("m", 0, self.x, 4000, 10 * Q, free, "kalshi", 6000, free)
        p.risk.maker_fill("m", 0, 1, 10 * Q, 0)
        self.assertEqual(p.risk.used["kalshi"], 600 * C)
        p.risk.reduce(1, 1, self.y, 5800, [(1, 10 * Q)], free)
        self.assertEqual(p.risk.used["kalshi"], 580 * C)
        with self.assertRaises(ProtocolError):  # the same units twice
            p.risk.reduce(2, 1, self.x, 100, [(1, 1)], free)
        p.risk.result(1, 2, [(5600, 6 * Q, 0)])  # 3.36 spent, four still held at .60
        self.assertEqual(p.risk.used["kalshi"], 336 * C + 240 * C)
        p.risk.reduce(2, 3, self.x, 100, [(1, 4 * Q)], free)
        self.assertEqual(p.risk.used["kalshi"], 576 * C)
        p.risk.result(2, 4, [(3900, 4 * Q, 0)])
        self.assertEqual(p.risk.used, {"kalshi": 336 * C, "polymarket": 400 * C - 156 * C})
        self.assertEqual((p.risk.event_qty, p.risk.open.base, set(p.risk.open.win)), (0, 0, {0}))

    def test_concurrent_peak_is_time_aligned(self):
        a = [[0, 5, 5], [10, 9, 0]]
        b = [[10, 4, 4], [20, 7, 7]]
        self.assertEqual(concurrent_peak([a, b]), 13)  # 9 within t=10 plus 4
        self.assertEqual(concurrent_peak([b, a]), 13)
        self.assertEqual(concurrent_peak([[[0, 5, 5], [9, 5, 0]], b]), 7)  # not 5 + 7


def simulate(seed):
    """Random legal traffic through both components."""
    rng, p, now, orders = Random(seed), Path(), 0, 0
    pairs = [(leg(p.space, v, c, f), leg(p.space, w, d, f)) for f in r.FAMILIES
             for v, w in (r.VENUES, r.VENUES[::-1]) for c, d in ("XY", "YX")]
    for _ in range(80):
        now += rng.choice((0, 1, S // 3, 2 * S))
        p.risk.advance(now)
        own, other = rng.choice(pairs)
        action = rng.random()
        if action < .3:
            orders += 1
            p.rest(orders, now, own, rng.randrange(500, 9500), rng.randrange(1, 10 * Q),
                   cap=rng.randrange(500, 9900))
        elif action < .55 and p.risk.rests:
            id = rng.choice(sorted(p.risk.rests))
            left = p.risk.rests[id].qty
            mark = lambda: rng.choice((None, rng.randrange(1, 10**4), rng.randrange(1, 10**4)))
            p.fill(id, now, rng.choice((left, rng.randint(1, left))), mark(), mark(),
                   rng.randrange(10 * C), rng.random() < .2)
        elif action < .6 and p.risk.rests:
            p.risk.terminate(rng.choice(sorted(p.risk.rests)), now)
        elif action < .8 and p.ledger.available(own):
            sell = rng.random() < .3
            p.send(now, own if sell else other, own, rng.randint(1, p.ledger.available(own)),
                   1 if sell else 9999, rng.choice(("primary", "retry", "final", "flatten")))
        elif p.risk.flights:
            id = rng.choice(sorted(p.risk.flights))
            left, taken = rng.randint(0, p.risk.flights[id].qty), []
            while left:
                qty = rng.choice((left, rng.randint(1, left)))
                taken.append((rng.randrange(1, 10**4), qty, rng.randrange(5 * C)))
                left -= qty
            p.arrive(id, now, taken, rng.choice((None, rng.randrange(1, 10**4))))
    return p


class Reconciliation(unittest.TestCase):
    def test_random_sequences(self):
        seen = [0] * 4
        for seed in range(400):
            with self.subTest(seed=seed):
                p = simulate(seed)
                row = p.event()
                # The risk vectors reach the same floor by a third route.
                self.assertEqual(p.risk.values.floor(), row["conditional"])
                self.assertEqual(p.risk.event_qty, row["held"] + row["pending"]
                                 + sum(x.qty for x in p.risk.rests.values()))
                if not p.risk.rests and not p.risk.flights:
                    self.assertEqual(p.risk.stress(), p.risk.loss())
                # Rebuild capital in use from what is still outstanding.
                cash = dict.fromkeys(r.VENUES, 0)
                for f in p.fills:
                    cash[p.space.legs[f["leg"]].venue] += f["qty"] * f["price"] * r.CASH + f["fee"]
                for a in p.attempts:
                    sign = -1 if a["side"] == "SELL" else 1
                    cash[p.space.legs[a["leg"]].venue] += sum(
                        sign * c * q * r.CASH + fee for c, q, fee in a["taken"] or ())
                for x in p.risk.rests.values():
                    cash[x.leg.venue] += x.qty * x.price * r.CASH + x.bound.of(x.qty)
                    cash[x.hedge_venue] += x.hold
                for x in p.risk.lots.values():
                    cash[x.hedge_venue] += x.hold
                for x in p.risk.flights.values():
                    cash[x.leg.venue] += x.cash
                self.assertEqual(cash, p.risk.used)
                for n, name in enumerate(("paired", "exited", "pending", "imputed")):
                    seen[n] += row[name] > 0
        self.assertTrue(all(n > 40 for n in seen), seen)

    def test_any_mutation_fails(self):
        p = simulate(next(s for s in range(400) if self.rich(simulate(s))))
        report = p.close()
        legs = rows()

        def fails(fills, attempts, masks, changed=report):
            with self.assertRaises(ProtocolError):
                reconcile(KEYS, masks, fills, attempts, changed)

        for n in range(len(p.fills)):
            for field in ("price", "qty", "fee"):
                fills = deepcopy(p.fills)
                fills[n][field] += 1
                fails(fills, p.attempts, legs)
        for n, attempt in enumerate(p.attempts):
            for level in range(len(attempt["taken"] or ())):
                for field in range(3):
                    attempts = deepcopy(p.attempts)
                    row = list(attempts[n]["taken"][level])
                    row[field] += 1
                    attempts[n]["taken"][level] = tuple(row)
                    fails(p.fills, attempts, legs)
        for n, row in enumerate(legs):
            for key in KEYS:
                fails(p.fills, p.attempts, legs[:n] + [(*row[:5], row[5] ^ {key})] + legs[n + 1:])
        checked = ("filled", "imputed", "paired", "exited", "held", "pending", "spread", "adverse",
                   "slippage", "unattributed", "residual_floor", "maker_fees", "hedge_fees",
                   "exit_fees", "net", "without_imputed", "conditional")
        for n in range(4):
            for name in checked:
                changed = deepcopy(report)
                changed["summaries"][n][name] = (changed["summaries"][n][name] or 0) + 1
                fails(p.fills, p.attempts, legs, changed)
        for n in range(9):
            for field in (2, 3, 5):
                changed = deepcopy(report)
                changed["summaries"][-1]["voids"][n][field] += 1
                fails(p.fills, p.attempts, legs, changed)

    def test_rehashed_mask_still_fails_on_pairing(self):
        p = Path()
        x, y = leg(p.space, "polymarket", "X"), leg(p.space, "kalshi", "Y")
        p.rest("m", 0, x, 4000, 10 * Q)
        p.fill("m", 0, 10 * Q, 5500)
        p.arrive(p.send(0, y, x, 10 * Q, 5900), 1, [(5500, 10 * Q, 0)], 5500)
        report = p.close()
        legs = [(*q[:5], q[5] | {"a"}) if q[1:4] == y.id else q for q in rows()]
        report["masks_sha256"] = Outcomes(KEYS, legs).masks_sha256
        with self.assertRaisesRegex(ProtocolError, "reconcile pair"):
            reconcile(KEYS, legs, p.fills, p.attempts, report)

    @staticmethod
    def rich(p):
        row = p.ledger.close()["summaries"][-1]
        return all(row[n] for n in ("paired", "exited", "held", "pending", "imputed", "spread",
                                    "unattributed"))

    def test_fee_share_residual_atoms_are_fifo(self):
        self.assertEqual(share(11, [1, 1, 1]), [4, 4, 3])
        self.assertEqual(share(0, [5, 1]), [0, 0])

    def test_classes_keep_first_key_order(self):
        space = Outcomes(range(1800), [("kalshi", "m", "b", "c", "total", set(range(900, 1800)))])
        self.assertEqual((space.size, space.first), (2, (0, 900)))


if __name__ == "__main__":
    unittest.main()
