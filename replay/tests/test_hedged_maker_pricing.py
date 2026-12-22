"""Hedged maker V1 claim routes and pure pricing. Expected amounts are worked by hand."""

import unittest

from replay.economic_sdk.bounds import StateBudget
from replay.economic_sdk.passive.books import Pair
from replay.fees.artifacts import source_from_bytes
from replay.fees.domain import (Asset, AssetAmount, AssetKind, Fixed, InstrumentEconomics, Role)
from replay.strategies.hedged_maker import pricing as p
from replay.strategies.hedged_maker.routes import build_routes

YES, NO = ("kalshi:K", "outcome"), ("kalshi:K", "complement")
A, B = ("polymarket:A", "outcome"), ("polymarket:B", "outcome")
MARKETS = {YES: "kalshi:K", NO: "kalshi:K", A: "polymarket:P", B: "polymarket:P"}
CENT = [(0, 10000, 100)]
KALSHI, PM = p.pinned_rules("kalshi", CENT), p.pinned_rules("polymarket", CENT)
ONE = p.Q


def money(text):
    whole, _, part = text.partition(".")
    return int(whole + part.ljust(18, "0"))


def plan(book):
    venue = book[0].partition(":")[0]
    return dict(instrument=book[0], orientation=book[1], venue=venue, lane=venue, price_scale="4",
                quantity_scale="2" if venue == "kalshi" else "6")


def fill(pair, bids, asks):
    """Set reference-token ladders in whole contracts, mirrored natively as each venue does."""
    unit = 10**6 if pair.pm else 100
    a, b = pair.books
    for mirror in (a, b):
        mirror.valid = True
        for side in mirror.sides:
            side.clear()
    a.sides[0].update({x: int(q * unit) for x, q in bids.items()})
    b.sides[0].update({p.U - x: int(q * unit) for x, q in asks.items()})
    if pair.pm:
        a.sides[1].update({x: int(q * unit) for x, q in asks.items()})
        b.sides[1].update({p.U - x: int(q * unit) for x, q in bids.items()})
    pair.healthy = True
    return pair


def pair(books, bids, asks):
    return fill(Pair(books, {k: plan(k) for k in books}, StateBudget()), bids, asks)


def kalshi(bids, asks):
    return pair((YES, NO), bids, asks)


def pm(bids, asks):
    return pair((A, B), bids, asks)


def fees(scenario="on"):
    economics = {}
    for book in MARKETS:
        venue = book[0].partition(":")[0]
        quote = Asset(AssetKind.USD if venue == "kalshi" else AssetKind.USDC, "test", venue)
        economics[book] = InstrumentEconomics(quote, Asset(AssetKind.OUTCOME, "test", str(book)),
                                              AssetAmount(quote, Fixed(1, 0)), 18,
                                              2 if venue == "kalshi" else 6, 4)
    source = source_from_bytes("https://example.invalid/test", 0, b"assumption")
    engine = p.pinned_engine(economics, scenario, dict(kalshi=(source,), polymarket=(source,)), 0)
    return p.Fees(engine, economics, MARKETS)


class NoFees:
    def quote(self, *_):
        return 0


# -- routes --------------------------------------------------------------------------

def snapshot(markets, *, provider="universe", coverage="EXHAUSTIVE", scope="full_game", outcomes=4):
    """``markets``: (id, family, keys of the first book). Kalshi has one ticker, PM two tokens."""
    space = [str(i) for i in range(outcomes)]
    claims, rows, plans, members = [], [], [], []
    for market, _, keys in markets:
        venue, _, name = market.partition(":")
        books = ([(market, "outcome"), (market, "complement")] if venue == "kalshi"
                 else [(f"{venue}:{name}{i}", "outcome") for i in (1, 2)])
        claims.append(dict(claim_id=market, outcome_keys=sorted(keys), space_shape_id="s"))
        members.append(dict(market_id=market, books=[
            dict(instrument=i, orientation=o) for i, o in books]))
        plans += map(plan, books)
        rows += [dict(instrument=i, orientation=o, market_id=market, status="MASKED", reason=None,
                      claim_id=market, space_shape_id="s", negated=bool(n))
                 for n, (i, o) in enumerate(books)]
    document = dict(event_id="game", claims=claims,
                    spaces=[dict(space_shape_id="s", scope=scope, coverage=coverage, best_of=None,
                                 outcome_keys=space)],
                    markets=[dict(market_id=m, market_type=f) for m, f, _ in markets])
    return dict(version=3, plans=plans, outcomes=dict(provider=provider, document=document),
                scopes=[dict(members=members, outcome_books=rows)])


class RouteTests(unittest.TestCase):
    def test_hedge_is_the_complement_on_the_other_venue(self):
        # Kalshi YES is {0,1}; the first PM token is the other side, {2,3}.
        got = build_routes(snapshot([("kalshi:K", "point_spread", "01"),
                                     ("polymarket:P", "point_spread", "23")]), 0)
        yes, no = ("kalshi:K", "outcome"), ("kalshi:K", "complement")
        p1, p2 = ("polymarket:P1", "outcome"), ("polymarket:P2", "outcome")
        self.assertEqual({(r.direction, r.book): r.hedge_book for r in got.routes},
                         {("make_pm", p1): yes, ("make_pm", p2): no,
                          ("make_k", yes): p1, ("make_k", no): p2})
        self.assertEqual([r.direction for r in got.routes], ["make_k"] * 2 + ["make_pm"] * 2)
        self.assertEqual(got.excluded, ())
        for route in got.routes:
            self.assertNotEqual(route.claim, route.hedge_claim)

    def test_least_id_wins_aliases_are_counted_and_a_valid_match_is_kept(self):
        late = [("kalshi:M", "total_points", "0"), ("polymarket:P", "total_points", "0")]
        first = build_routes(snapshot(late), 0)
        both = snapshot([("kalshi:K", "total_points", "123"), *late])
        fresh = build_routes(both, 0)
        self.assertEqual(fresh.matches[0].kalshi.market, "kalshi:K")
        self.assertEqual(fresh.matches[0].aliases, ("kalshi:M",))
        self.assertEqual(fresh.excluded, (("kalshi:M", "alias"),))
        self.assertEqual(len(fresh.routes), 4)
        kept = build_routes(both, 0, first.matches)
        self.assertEqual(kept.matches[0].kalshi, first.matches[0].kalshi)
        self.assertEqual(kept.matches[0].aliases, ("kalshi:K",))
        gone = build_routes(snapshot([("kalshi:K", "total_points", "123"), late[1]]), 0, first.matches)
        self.assertEqual(gone.matches[0].kalshi.market, "kalshi:K")

    def test_near_keys_and_other_families_do_not_match(self):
        got = build_routes(snapshot([("kalshi:K", "point_spread", "01"),
                                     ("polymarket:P", "point_spread", "0"),
                                     ("polymarket:Q", "total_points", "01"),
                                     ("polymarket:R", "player_prop", "01"),
                                     ("limitless:L", "point_spread", "01")]), 0)
        self.assertEqual(got.routes, ())
        self.assertEqual(got.excluded, (("kalshi:K", "unmatched"), ("limitless:L", "venue"),
                                        ("polymarket:P", "unmatched"), ("polymarket:Q", "unmatched"),
                                        ("polymarket:R", "family")))

    def test_unproven_shapes_are_excluded_with_a_reason(self):
        rows = [("kalshi:K", "point_spread", "01"), ("polymarket:P", "point_spread", "01")]
        for options, reason in ((dict(coverage="INCOMPLETE_COVERAGE"), "partition"),
                                (dict(scope="first_half"), "scope"),
                                (dict(provider=None), "outcomes_unavailable")):
            got = build_routes(snapshot(rows, **options), 0)
            self.assertEqual((got.routes, got.excluded),
                             ((), (("kalshi:K", reason), ("polymarket:P", reason))))
        void = snapshot(rows)
        for row in void["scopes"][0]["outcome_books"][:2]:
            row.update(status="VOID_UNSUPPORTED")
        self.assertEqual(build_routes(void, 0).excluded,
                         (("kalshi:K", "VOID_UNSUPPORTED"), ("polymarket:P", "unmatched")))
        scaled = snapshot(rows)
        scaled["plans"][0]["quantity_scale"] = "6"
        self.assertIn(("kalshi:K", "scale"), build_routes(scaled, 0).excluded)
        bent = snapshot(rows)
        bent["scopes"][0]["outcome_books"][1]["negated"] = False
        self.assertIn(("kalshi:K", "partition"), build_routes(bent, 0).excluded)


# -- admission and exits -------------------------------------------------------------

class Case(unittest.TestCase):
    def setUp(self):
        # A and YES are the same claim, so BUY A hedges with NO and BUY YES with B.
        got = build_routes(self.game(), 0)
        self.make_a, self.make_b = got.get("make_pm", A), got.get("make_pm", B)
        self.make_yes, self.make_no = got.get("make_k", YES), got.get("make_k", NO)

    @staticmethod
    def game():
        snap = snapshot([("kalshi:K", "moneyline_2way", "01"), ("polymarket:P", "moneyline_2way", "01")])
        text = {"polymarket:P1": "polymarket:A", "polymarket:P2": "polymarket:B"}
        for rows in (snap["plans"], snap["scopes"][0]["outcome_books"],
                     snap["scopes"][0]["members"][1]["books"]):
            for row in rows:
                row["instrument"] = text.get(row["instrument"], row["instrument"])
        return snap


class AdmissionTests(Case):
    def pm_maker(self, no_asks, *, model=None, debits=None, size=10 * ONE):
        # NO asks are YES bids at one minus the price.
        k = kalshi({p.U - x: q for x, q in no_asks.items()}, {4600: 50})
        return p.admit(self.make_a, size, pm({4000: 100}, {4100: 100}), k, debits or p.Debits(),
                       model or fees(), PM, KALSHI)

    def test_spec_step_2_clears_the_hurdle(self):
        self.assertEqual(self.make_a.hedge_book, NO)
        quote, reason = self.pm_maker({5500: 10})
        # Taker .07*10*.55*.45 = .17325; 5.50 + .17325 rounds up to 5.68, so .18. PM maker 0.
        # 10 - 4 - 5.50 - .18 = .32, less the .10 hurdle leaves .22.
        self.assertEqual(reason, "ok")
        self.assertEqual((quote.price, quote.hedge_best, quote.last, quote.cap), (4000, 5500, 5500, 5700))
        self.assertEqual((quote.hedge_cost, quote.maker_fee, quote.hedge_fee, quote.margin),
                         (money("5.5"), 0, money("0.18"), money("0.22")))

    def test_spec_step_2_thin_best_fails_before_fees(self):
        # .55 + 9*.60 = 5.95; 10 - 4 - 5.95 = .05, under .10 with no fee at all.
        self.assertEqual(self.pm_maker({5500: 1, 6000: 9}, model=NoFees()), (None, "margin"))

    def test_margin_boundary_is_inclusive(self):
        # 10 - 4 - 5.90 = .10 exactly; one PM price atom more on the hedge fails.
        self.assertEqual(self.pm_maker({5900: 10}, model=NoFees())[0].margin, 0)
        self.assertEqual(self.pm_maker({5901: 10}, model=NoFees())[1], "margin")

    def test_blocking_reasons(self):
        self.assertEqual(self.pm_maker({5500: 9})[1], "depth")
        self.assertEqual(self.pm_maker({5500: 10}, size=4 * ONE)[1], "minimum")
        self.assertEqual(self.pm_maker({5500: 10}, size=5 * ONE + 10**4)[1], "minimum")  # Kalshi whole
        self.assertEqual(self.pm_maker({})[1], "book")
        self.assertEqual(self.pm_maker({5400: 10})[1], "book")  # YES .46 bid crosses the .46 ask
        self.assertEqual(self.pm_maker({5500 + i: .4 for i in range(25)})[1], "depth")  # 25 levels
        empty = fees()
        empty.economics.clear()
        self.assertEqual(self.pm_maker({5500: 10}, model=empty)[1], "fee")
        self.assertEqual(p.admit(None, 1, None, None, None, None, None, None), (None, "route"))

    def test_debited_depth_blocks_and_moves_the_walk(self):
        k = kalshi({4500: 10, 4400: 10}, {4600: 50})
        maker, debits = pm({4000: 100}, {4100: 100}), p.Debits()
        debits.spend(k, NO, "BUY", ((5500, 6 * ONE),))
        quote, _ = p.admit(self.make_a, 10 * ONE, maker, k, debits, NoFees(), PM, KALSHI)
        # Four left at .55, then six at .56.
        self.assertEqual((quote.hedge_best, quote.last, quote.cap), (5500, 5600, 5800))
        self.assertEqual(quote.hedge_cost, money("5.56"))

    def test_sub_cent_levels_are_joined_and_hedged_exactly(self):
        k = kalshi({4455: 10}, {4600: 50})  # NO ask .5545
        quote, reason = p.admit(self.make_a, 10 * ONE, pm({4050: 7}, {4100: 9}), k, p.Debits(), fees(),
                                PM, KALSHI)
        # .7*.5545*.4455 = .172920825 -> .172921; 5.717921 rounds to 5.72, a .175 fee.
        # 10 - 4.05 - 5.545 - .175 - .10 = .13. The .5745 cap rounds down to .57.
        self.assertEqual((reason, quote.price, quote.last, quote.cap), ("ok", 4050, 5545, 5700))
        self.assertEqual((quote.hedge_fee, quote.margin), (money("0.175"), money("0.13")))

    def test_kalshi_no_side_maker_in_both_fee_scenarios(self):
        # BUY NO at .40 (YES ask .60), hedged by BUY A at .55 on PM: .5*.55*.45 = .12375.
        self.assertEqual(self.make_no.hedge_book, A)
        k, hedge = kalshi({5900: 30}, {6000: 30}), pm({5400: 30}, {5500: 30})
        # Maker .0175*10*.24 = .042; 4.042 rounds up to 4.05, so .05.
        for scenario, maker_fee, margin in (("on", "0.05", "0.22625"), ("off", "0", "0.27625")):
            quote, _ = p.admit(self.make_no, 10 * ONE, k, hedge, p.Debits(), fees(scenario), KALSHI, PM)
            self.assertEqual((quote.price, quote.maker_fee, quote.hedge_fee, quote.margin),
                             (4000, money(maker_fee), money("0.12375"), money(margin)))

    def test_recheck_keeps_the_original_cap_and_covers_accumulated_fills(self):
        k, hedge = kalshi({4000: 30}, {4100: 30}), pm({4400: 30}, {4500: 30})
        quote, _ = p.admit(self.make_yes, 10 * ONE, k, hedge, p.Debits(), fees(), KALSHI, PM)
        self.assertEqual((quote.route.hedge_book, quote.last, quote.cap), (B, 5600, 5800))
        # Two filled for a .0175*2*.24 = .0084 -> .01 fee; eight rest: .0336 -> .04.
        got, reason = p.recheck(quote, 8 * ONE, k, hedge, p.Debits(), fees(), PM,
                                filled=2 * ONE, paid=money("0.01"))
        self.assertEqual((reason, got.cap, got.maker_fee, got.hedge_cost),
                         ("ok", 5800, money("0.05"), money("5.6")))
        fill(hedge, {4100: 30}, {4500: 30})  # B now asks .59, past the .58 cap
        self.assertEqual(p.recheck(quote, 10 * ONE, k, hedge, p.Debits(), NoFees(), PM), (None, "depth"))
        hedge.healthy = False
        self.assertEqual(p.recheck(quote, 10 * ONE, k, hedge, p.Debits(), NoFees(), PM), (None, "book"))


class DepthTests(Case):
    def test_spec_step_3_primary_and_retry_accounting(self):
        model = fees()
        def charge(taken, order=p.FeeOrder("o", NO, "BUY", Role.TAKER)):
            total = 0
            for price, quantity in taken:
                fee, order = model.charge(order, price, quantity, 5)
                total += fee
            return total
        k, debits = kalshi({4400: 6, 4300: 10}, {4600: 50}), p.Debits()
        got = p.execute(k, NO, "BUY", 10 * ONE, 5700, debits)
        self.assertEqual(got.taken, ((5600, 6 * ONE), (5700, 4 * ONE)))
        self.assertEqual(got.consumed[1], (5700, 10 * ONE))  # displayed, never what we bought
        cost = got.cost * p.PRODUCT
        self.assertEqual(cost, money("5.64"))
        # .42*.56*.44 = .103488 -> 3.463488 -> 3.47: .11. .28*.57*.43 = .068628 -> 2.35: .07.
        self.assertEqual(charge(got.taken), money("0.18"))
        q, h0, h1 = 10 * ONE, 5500, 5600
        spread = q * (p.U - 4000 - h0) * p.PRODUCT
        adverse, slippage = q * (h0 - h1) * p.PRODUCT, q * h1 * p.PRODUCT - cost
        self.assertEqual((spread, adverse, slippage), (money("0.5"), -money("0.1"), -money("0.04")))
        self.assertEqual(spread + adverse + slippage - charge(got.taken), money("0.18"))
        # Only six inside .56, then four at .59: .28*.59*.41 = .067732 -> 2.43, a .07 fee.
        first = p.execute(k, NO, "BUY", q, 5600, debits)
        self.assertEqual((first.filled_atoms, first.depth_limited), (6 * ONE, True))
        fill(k, {4100: 4}, {4600: 50})
        second = p.execute(k, NO, "BUY", 4 * ONE, 5900, debits)
        cost = (first.cost + second.cost) * p.PRODUCT
        fee = charge(first.taken) + charge(second.taken)
        self.assertEqual((cost, fee), (money("5.72"), money("0.18")))
        self.assertEqual(q * p.PAYOUT - q * 4000 * p.PRODUCT - cost - fee, money("0.1"))

    def test_spec_step_3_debit_sequence_and_break(self):
        k, debits = kalshi({4400: 6}, {4600: 50}), p.Debits()
        def left():
            debits.sync(k)
            return sum(q for _, q in p.levels(k, NO, "BUY", debits)) // ONE
        debits.spend(k, NO, "BUY", ((5600, 6 * ONE),))
        seen = []
        for displayed in (6, 6, 8, 7):
            fill(k, {4400: displayed}, {4600: 50})
            seen.append(left())
        self.assertEqual(seen, [0, 0, 2, 1])
        fill(k, {4400: 9}, {4600: 50})
        debits.reset(k)
        self.assertEqual(left(), 0)
        fill(k, {4400: 12, 4300: 5}, {4600: 50})  # three added, and a key never debited
        self.assertEqual(left(), 8)
        self.assertEqual(debits.count, 1)

    def test_debits_fail_closed(self):
        k, debits = kalshi({4400: 6}, {4600: 50}), p.Debits(limit=1)
        with self.assertRaises(ValueError):
            debits.spend(k, NO, "BUY", ((5600, 7 * ONE),))
        self.assertEqual(debits.count, 0)
        debits.spend(k, NO, "BUY", ((5600, ONE),))
        with self.assertRaisesRegex(ValueError, "limit"):
            debits.spend(k, YES, "BUY", ((4600, ONE),))
        fill(k, {4400: 7}, {4600: 50})
        with self.assertRaisesRegex(ValueError, "synced"):
            list(p.levels(k, NO, "BUY", debits))

    def test_kalshi_ladders_come_from_the_two_bid_books(self):
        k = kalshi({4000: 1, 3950: 2}, {4405: 3, 4500: 4})
        self.assertEqual(list(p.levels(k, YES, "SELL")), [(4000, ONE), (3950, 2 * ONE)])
        self.assertEqual(list(p.levels(k, YES, "BUY")), [(4405, 3 * ONE), (4500, 4 * ONE)])
        self.assertEqual(list(p.levels(k, NO, "BUY")), [(6000, ONE), (6050, 2 * ONE)])
        self.assertEqual(list(p.levels(k, NO, "SELL")), [(5595, 3 * ONE), (5500, 4 * ONE)])
        k.books[0].sides[1][4405] = 300
        with self.assertRaisesRegex(ValueError, "native asks"):
            list(p.levels(k, YES, "BUY"))

    def test_pm_mirror_is_one_pool(self):
        book, debits = pm({4000: 10}, {4500: 10}), p.Debits()
        got = p.execute(book, A, "BUY", 20 * ONE, None, debits)
        self.assertEqual((got.filled_atoms, got.depth_limited), (10 * ONE, True))
        self.assertEqual(list(p.levels(book, B, "SELL")), [(5500, 10 * ONE)])
        # Selling B at .55 takes the same units as buying A at .45.
        debits.spend(book, B, "SELL", ((5500, 6 * ONE),))
        self.assertEqual(list(p.levels(book, A, "BUY", debits)), [(4500, 4 * ONE)])
        self.assertEqual(list(p.levels(book, B, "BUY", debits)), [(6000, 10 * ONE)])
        self.assertEqual(debits.count, 1)


class RoundingTests(unittest.TestCase):
    def test_limits_round_toward_us_strictly_inside_the_unit_interval(self):
        banded = p.pinned_rules("kalshi", [(0, 1000, 10), (1000, 9000, 100), (9000, 10000, 10)])
        cases = ((KALSHI, "BUY", 5745, 5700), (KALSHI, "SELL", 3545, 3600), (KALSHI, "BUY", 5700, 5700),
                 (KALSHI, "SELL", 3600, 3600), (KALSHI, "BUY", 12000, 9900), (KALSHI, "SELL", -300, 100),
                 (KALSHI, "BUY", 99, None), (KALSHI, "SELL", 9901, None),
                 (banded, "BUY", 1099, 1000), (banded, "BUY", 999, 990), (banded, "SELL", 8901, 9000),
                 (banded, "SELL", 991, 1000), (banded, "BUY", 9999, 9990))
        for rules, side, target, expected in cases:
            self.assertEqual(rules.limit(side, target), expected, (side, target))
        for bands in ([], [(0, 100, 0)], [(500, 900, 10), (0, 500, 10)], [(0, 10001, 1)]):
            with self.assertRaises(ValueError):
                p.pinned_rules("kalshi", bands)

    def test_sizes(self):
        fractional = p.pinned_rules("kalshi", CENT, fractional=True)
        for rules, role, atoms, expected in (
                (PM, "taker", 5 * ONE - 1, 0), (PM, "taker", 5 * ONE + 9999, 5 * ONE),
                (PM, "maker", 5_010_000, 5_010_000), (KALSHI, "taker", 1_990_000, ONE),
                (fractional, "taker", 1_999_999, 1_990_000), (fractional, "taker", 9999, 0),
                (fractional, "maker", 1_990_000, ONE)):
            self.assertEqual(rules.size(atoms, role), expected)

    def test_scale_conversion_is_exact(self):
        self.assertEqual((p.rescale(1, 2, 6), p.rescale(10**4, 6, 2)), (10**4, 1))
        for bad in (10**4 + 1, -1, 1.0, True):
            with self.assertRaises(ValueError):
                p.rescale(bad, 6, 2)
        with self.assertRaises(ValueError):  # Kalshi cannot trade a millionth
            fees().quote(YES, "BUY", Role.TAKER, ((5000, ONE + 1),))


class FeeTests(unittest.TestCase):
    def test_per_fill_rounding_and_state(self):
        model = fees()
        order = start = p.FeeOrder("o", YES, "BUY", Role.MAKER)
        # Each five at .40: .0175*5*.24 = .021; 2.021 rounds to 2.03, so .03 per partial.
        for _ in range(2):
            fee, order = model.charge(order, 4000, 5 * ONE, 7)
            self.assertEqual(fee, money("0.03"))
        self.assertEqual((order.index, order.state.last_fill_index), (2, 1))
        before = order
        self.assertEqual(model.quote(YES, "BUY", Role.MAKER, ((4000, 10 * ONE),)), money("0.05"))
        self.assertEqual((order, start.state, start.index), (before, None, 0))

    def test_pm_five_places_and_maker_free(self):
        model = fees()
        # .01*.05*.2475 = .00012375 rounds up to .00013; a sale pays the same.
        for side in ("BUY", "SELL"):
            self.assertEqual(model.quote(A, side, Role.TAKER, ((5500, 10**4),)), money("0.00013"))
        self.assertEqual(model.quote(A, "BUY", Role.MAKER, ((5500, 10 * ONE),)), 0)

    def test_kalshi_sale_rounds_the_proceeds_down(self):
        # 10 at .39: 3.90 - .16653 = 3.73347 -> 3.73, so .17. Maker-off takers pay the same.
        for scenario in ("on", "off"):
            self.assertEqual(fees(scenario).quote(YES, "SELL", Role.TAKER, ((3900, 10 * ONE),)),
                             money("0.17"))


class ExitTests(Case):
    def flatten(self, ask, quantity=10 * ONE, *, model=None, bid_size=30, **options):
        k = kalshi({p.U - ask: 30}, {9000: 30})
        return p.flatten(self.make_a, quantity, pm({3900: bid_size}, {4100: 30}), k, p.Debits(),
                         model or fees(), PM, KALSHI, **options)

    def test_cheaper_equivalent_complement_wins(self):
        # Sale: 10 - 3.90 + .5*.39*.61 = 6.21895.
        # Hedge at .60: 6 + .168 -> 6.17. At .61: 6.10 + .16653 -> 6.27.
        got = self.flatten(6000)
        self.assertEqual((got.kind, got.book, got.side, got.limit), ("hedge", NO, "BUY", 9900))
        self.assertEqual((got.local_cost, got.hedge_cost), (money("6.21895"), money("6.17")))
        got = self.flatten(6100)
        self.assertEqual((got.kind, got.book, got.side, got.limit), ("local", A, "SELL", 100))
        self.assertEqual(got.hedge_cost, money("6.27"))

    def test_tie_is_local(self):
        self.assertEqual(self.flatten(6100, model=NoFees()).kind, "local")
        self.assertEqual(self.flatten(6099, model=NoFees()).kind, "hedge")

    def test_common_size_and_blocked_routes(self):
        # Only three bid locally: costs compare on three, the order keeps its size.
        got = self.flatten(6200, model=NoFees(), bid_size=3)
        self.assertEqual((got.kind, got.common, got.size), ("local", 3 * ONE, 10 * ONE))
        self.assertEqual((got.local_cost, got.hedge_cost), (money("1.83"), money("1.86")))
        # Four is under PM's minimum, so only the Kalshi hedge is legal.
        got = self.flatten(9000, 4 * ONE)
        self.assertEqual((got.kind, got.local_cost), ("hedge", None))
        self.assertEqual(self.flatten(6000, remote=False).kind, "local")
        self.assertIsNone(self.flatten(6000, 4 * ONE, remote=False))
        self.assertIsNone(self.flatten(6000, ONE // 2))

    def test_twenty_level_cap_blocks_admission_but_only_shortens_an_exit(self):
        # NO asks at .30, .31 ... hold one each: 25 levels offer 25, the cap allows 20.
        k = kalshi({7000 - 100 * i: 1 for i in range(25)}, {8000: 30})
        args = self.make_a, 22 * ONE, pm({1000: 30}, {4100: 30}), k, p.Debits(), NoFees(), PM, KALSHI
        self.assertEqual(p.admit(*args), (None, "depth"))
        self.assertEqual(p.execute(k, NO, "BUY", 22 * ONE).filled_atoms, 20 * ONE)
        got = p.flatten(*args, local=False)
        self.assertEqual((got.size, got.common), (22 * ONE, 20 * ONE))
        # The cap is what blocked: 20 across exactly 20 levels is allowed.
        self.assertEqual(p.admit(args[0], 20 * ONE, *args[2:])[1], "ok")

    def test_stage_limits(self):
        quote, _ = p.admit(self.make_a, 10 * ONE, pm({4050: 30}, {4100: 30}), kalshi({4500: 30}, {4600: 30}),
                           p.Debits(), fees(), PM, KALSHI)
        limits = [p.stage_limit(quote, *args) for args in (
            ("primary", "BUY", KALSHI), ("retry", "BUY", KALSHI), ("final", "SELL", PM),
            ("final", "BUY", KALSHI), ("flatten", "SELL", PM), ("flatten", "BUY", KALSHI))]
        # L = .55. Sell at .3550 or better -> .36; buy at .6450 or better -> .64.
        self.assertEqual(limits, [5700, 5900, 3600, 6400, 100, 9900])
        with self.assertRaises(ValueError):
            p.stage_limit(quote, "primary", "SELL", PM)


if __name__ == "__main__":
    unittest.main()
