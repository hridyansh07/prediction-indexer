"""Pure integer pricing for the hedged maker (HEDGED_MAKER_V1 §§2-3).

Quantities are 10^-6 contracts, prices 10^-4 and money 10^-18. Native atoms are
converted exactly here and nowhere else. A ``pair`` is the passive SDK's
``Pair``: ``keys`` (reference book first), ``plans``, ``pm``, ``healthy`` and two
raw mirrors in ``books``. Reference coordinates are Kalshi YES or the first PM
token; the other book is the same liquidity seen from the other side.
"""

from collections import OrderedDict
from dataclasses import dataclass, replace

from replay.economic_fills import Fill, walk
from replay.fees import FeeEngine, Policy, Resolver
from replay.fees.domain import (AssetKind, Component, Context, HypotheticalFill, Multiplier, Notional,
                                Probability, Product, Quantity, QuotePrice, Rate, Role, Side, Venue,
                                fixed)
from replay.fees.engine import OrderState
from replay.fees.schedules import Catalog, Kalshi, KalshiKind, Polymarket, Schedule, Scope

U = 10**4          # one, in price atoms
Q = 10**6          # one contract, in quantity atoms
PRODUCT = 10**8    # money atoms per price atom x quantity atom
PAYOUT = 10**12    # money atoms paid by one quantity atom
HURDLE = 100       # .005 + .005 per contract, in price atoms
MAX_LEVELS = 20
MAX_DEBITS = 100_000
SLIP = {"primary": 200, "retry": 400, "final": 500}


def rescale(atoms, source, target):
    """Convert between decimal scales exactly, or fail."""
    if type(atoms) is not int or atoms < 0:
        raise ValueError("nonnegative integer atoms required")
    if target >= source:
        return atoms * 10**(target - source)
    value, rest = divmod(atoms, 10**(source - target))
    if rest:
        raise ValueError("inexact scale conversion")
    return value


# -- order rules ---------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Rules:
    """One market's order entry: ``[lo, hi, tick)`` bands and (step, minimum) sizes."""

    bands: tuple[tuple[int, int, int], ...]
    maker: tuple[int, int]
    taker: tuple[int, int]
    min_notional: int = 0  # money, tested at the limit price

    def __post_init__(self):
        end = 0
        for lo, hi, tick in self.bands:
            if not end <= lo < hi <= U or tick <= 0:
                raise ValueError("bands must be sorted, disjoint and inside [0, 1]")
            end = hi
        if (not self.bands or self.min_notional < 0
                or any(step <= 0 or least < step for step, least in (self.maker, self.taker))):
            raise ValueError("invalid order rules")

    def size(self, quantity, role="taker"):
        """Largest legal size within ``quantity``; zero when below the minimum."""
        step, least = getattr(self, role)
        legal = quantity // step * step
        return legal if legal >= least else 0

    def limit(self, side, target):
        """Buy limits round down and sell limits up, strictly inside (0, 1)."""
        if side == "BUY":
            for lo, hi, tick in reversed(self.bands):
                top = min(target, hi - 1, U - 1)
                if top >= lo:
                    price = lo + (top - lo) // tick * tick
                    if price > 0:
                        return price
        elif side == "SELL":
            for lo, hi, tick in self.bands:
                price = lo - (lo - max(target, lo, 1)) // tick * tick
                if price < min(hi, U):
                    return price
        else:
            raise ValueError("side must be BUY or SELL")
        return None

    def notional(self, price, quantity):
        return price * quantity * PRODUCT >= self.min_notional


def pinned_rules(venue, bands, *, fractional=False, min_notional=0):
    """§2 sizes: PM 5 by .01 always; Kalshi 1, or .01 IOC after fractional prints."""
    if venue == "polymarket":
        maker = taker = Q // 100, 5 * Q
    elif venue == "kalshi":
        maker, taker = (Q, Q), ((Q // 100, Q // 100) if fractional else (Q, Q))
    else:
        raise ValueError("unsupported venue")
    return Rules(tuple(map(tuple, bands)), maker, taker, min_notional)


# -- effective ladders and debits ----------------------------------------------------

def _reference(pair, book, side):
    """The (token, reference side) our order takes from; side 0 is bids, 1 asks."""
    if side not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")
    token = pair.keys.index(book)
    return token, int(side == "BUY") ^ token


def _factor(pair):
    plans = [pair.plans[key] for key in pair.keys]
    if any(p["price_scale"] != "4" or p["quantity_scale"] != ("6" if pair.pm else "2") for p in plans):
        raise ValueError("unsupported native scales")
    return 1 if pair.pm else Q // 100


class Debits:
    """One path's consumed depth, one entry per reference price of each market.

    Call ``sync`` after every cut that touches the pair and ``reset`` at the
    re-anchor after a break. An entry lasts for the path's life, because §3
    zeroes every previously debited key at a break.
    """

    def __init__(self, limit=MAX_DEBITS):
        self.limit, self.count = limit, 0
        self._markets = {}  # reference book -> {(side, price): [displayed, available]}

    def sync(self, pair):
        """D to D' leaves min(D', max(0, B + D' - D)); an unchanged level stays put."""
        entries = self._markets.get(pair.keys[0])
        if entries:
            factor = _factor(pair)
            for (side, price), entry in entries.items():
                new = pair.depth(side, price) * factor
                old, left = entry
                if new != old:
                    entry[:] = new, min(new, max(0, left + new - old))

    def reset(self, pair):
        entries = self._markets.get(pair.keys[0])
        if entries:
            factor = _factor(pair)
            for (side, price), entry in entries.items():
                entry[:] = pair.depth(side, price) * factor, 0

    def available(self, pair, side, price, displayed):
        entry = self._markets.get(pair.keys[0], {}).get((side, price))
        if entry is None:
            return displayed
        if entry[0] != displayed:
            raise ValueError("debits not synced to the displayed book")
        return entry[1]

    def spend(self, pair, book, side, taken):
        """Debit the ``taken`` levels of a fill, at the native prices of ``book``."""
        token, ref = _reference(pair, book, side)
        factor, changes = _factor(pair), {}
        for native, quantity in taken:
            key = ref, U - native if token else native
            displayed = pair.depth(*key) * factor
            left = self.available(pair, *key, displayed) - quantity
            if key in changes or quantity <= 0 or left < 0:
                raise ValueError("debit exceeds available depth")
            changes[key] = [displayed, left]
        entries = self._markets.get(pair.keys[0], {})
        count = self.count + len(changes.keys() - entries.keys())
        if count > self.limit:
            raise ValueError("debit key limit exceeded")
        self._markets.setdefault(pair.keys[0], entries).update(changes)
        self.count = count


def levels(pair, book, side, debits=None):
    """Yield (price, quantity) best first for our BUY or SELL of ``book``.

    PM shows one pool of liquidity on two tokens, so only the reference token is
    read. Kalshi asks are the other book's bids. ``debits=None`` is displayed depth.
    """
    token, ref = _reference(pair, book, side)
    factor = _factor(pair)
    if pair.pm:
        source, mirrored = pair.books[0].sides[ref], False
    else:
        if pair.books[0].sides[1] or pair.books[1].sides[1]:
            raise ValueError("Kalshi native asks are not a known shape")
        source, mirrored = pair.books[ref].sides[0], bool(ref)
    for price in sorted(source, reverse=mirrored or not ref):  # best reference price first
        quantity = source[price] * factor
        at = U - price if mirrored else price
        if debits is not None:
            quantity = debits.available(pair, ref, at, quantity)
        if quantity:
            yield (U - at if token else at), quantity


def best(pair, book, side, debits=None):
    return next(levels(pair, book, side, debits), (None, 0))[0]


def two_sided(pair, book, debits=None):
    """Healthy with both effective sides present and uncrossed."""
    if not pair.healthy:
        return False
    bid, ask = best(pair, book, "SELL", debits), best(pair, book, "BUY", debits)
    return bid is not None and ask is not None and bid < ask


def execute(pair, book, side, quantity, limit=None, debits=None, *, strict=False):
    """Walk effective depth within ``limit``. Nothing is debited here.

    ``cost`` is price x quantity atoms (proceeds for a SELL); multiply by PRODUCT.
    Past MAX_LEVELS an order fills only partly; ``strict`` (admission) raises instead.
    """
    ladder, depth = [], 0
    for level in levels(pair, book, side, debits):
        if depth >= quantity or limit is not None and (
                level[0] > limit if side == "BUY" else level[0] < limit):
            break
        if len(ladder) == MAX_LEVELS:
            if strict:
                raise LevelLimit("walk exceeds the level limit")
            break
        ladder.append(level)
        depth += level[1]
    return walk(tuple(ladder), (quantity,))[0]


class LevelLimit(ValueError):
    """A walk would take more than MAX_LEVELS levels."""


# -- fees ----------------------------------------------------------------------------

class FeeUnavailable(ValueError):
    """The pinned schedule cannot price this fill as an exact quote-only fee."""


@dataclass(frozen=True, slots=True)
class FeeOrder:
    """One order's fee state. ``Fees.charge`` returns the next one."""

    key: str
    book: tuple[str, str]
    side: str
    role: Role
    index: int = 0
    state: OrderState | None = None


def pinned_engine(economics, scenario, sources, reference_time):
    """The two §3 scenarios: ``on`` charges Kalshi makers .0175, ``off`` nothing.

    ``economics`` maps book to InstrumentEconomics and ``sources`` maps venue to
    its Fee SDK Source tuple. PM is .05 taker only. Effective dates stay unknown.
    """
    kind = {"on": KalshiKind.MAKER, "off": KalshiKind.QUADRATIC}[scenario]
    models = {"kalshi": (Kalshi(kind, Multiplier(1, 0)), 6),
              "polymarket": (Polymarket(Rate(5, 2), 1, True), 5)}
    schedules = []
    for (instrument, orientation), econ in economics.items():
        venue, _, native = instrument.partition(":")
        model, scale = models[venue]
        scope = Scope(Venue(venue), Product.CLOB, instrument=native, orientation=orientation)
        schedules.append(Schedule(Component.PLATFORM, scope, econ, econ.quote, scale, model,
                                  sources[venue], None, None, None, "hedged-maker-v1", scenario))
    return FeeEngine(Policy(), Resolver(Catalog.build(tuple(schedules)), reference_time=reference_time))


class Fees:
    """Fee SDK calls in policy units. Refunds and rebates must be off, which also
    makes each fill's fee independent of the order's carry, so quotes can be cached.
    """

    def __init__(self, engine, economics, markets, account="hedged_maker_v1", memo_limit=65536):
        policy = engine.policy
        if engine.resolver is None or policy.include_rounding_refunds or policy.include_account_rebates:
            raise ValueError("a pinned engine without refunds or rebates is required")
        self.engine, self.economics, self.contexts = engine, dict(economics), {}
        for book, econ in self.economics.items():
            venue, _, native = book[0].partition(":")
            if (econ.payout.asset != econ.quote or econ.payout.amount.value != 1
                    or econ.quote.kind is AssetKind.OUTCOME or econ.price_scale != 4):
                raise ValueError("unit payout in the quote asset required")
            self.contexts[book] = Context(Venue(venue), Product.CLOB,
                                          markets[book].removeprefix(venue + ":"), None, None, None,
                                          native, book[1], account, "hypothetical")
        self._memo, self._limit = OrderedDict(), memo_limit

    def charge(self, order, price, quantity, time):
        """Assess one actual fill: (fee, the order's next FeeOrder)."""
        econ = self.economics.get(order.book)
        if econ is None:
            raise FeeUnavailable("no economics for this book")
        limit = QuotePrice(price, 4)
        size = Quantity(rescale(quantity, 6, econ.quantity_scale), econ.quantity_scale)
        notional = Notional(econ.quote, fixed(limit.value * size.value, econ.quote_scale))
        fill = HypotheticalFill(f"{order.key}:{order.index}", self.contexts[order.book], econ,
                                Side[order.side], limit, Probability(price, 4), size, notional, time,
                                order.role, order.key, order.index, order.index == 0,
                                counterfactual_revision=order.key)
        result, state = self.engine.assess(fill, order_state=order.state)
        if result.net_deltas is None:
            raise FeeUnavailable("unknown fee schedule")
        deltas = {d.asset: rescale(abs(d.atoms), d.scale, 18) * (1 if d.atoms >= 0 else -1)
                  for d in result.net_deltas}
        sign = 1 if order.side == "BUY" else -1
        if set(deltas) != {econ.quote, econ.outcome} or deltas[econ.outcome] != sign * quantity * PAYOUT:
            raise FeeUnavailable("fee is not quote-only")
        fee = -sign * price * quantity * PRODUCT - deltas[econ.quote]
        return fee, replace(order, index=order.index + 1, state=state)

    def quote(self, book, side, role, fills):
        """Prospective fee of a fresh order filling ``fills``. Touches no real order."""
        total = 0
        for price, quantity in fills:
            key = book, side, role, price, quantity
            fee = self._memo.get(key)
            if fee is None:
                fee, _ = self.charge(FeeOrder("quote", book, side, role), price, quantity, 0)
                self._memo[key] = fee
                if len(self._memo) > self._limit:
                    self._memo.popitem(last=False)
            else:
                self._memo.move_to_end(key)
            total += fee
        return total


# -- admission -----------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Quote:
    """An admitted maker BUY and the hedge terms frozen with it."""

    route: object
    price: int
    size: int
    hedge_best: int
    last: int         # L, the worst hedge price the full walk needed
    cap: int          # primary limit: L + .02 on the hedge grid
    hedge_cost: int   # money, as are the fees and margin
    maker_fee: int
    hedge_fee: int
    margin: int       # left after costs, fees and the hurdle; never negative


def _cover(route, price, size, maker, hedge, debits, fees, rules, cap, filled, paid):
    if not two_sided(maker, route.book, debits) or not two_sided(hedge, route.hedge_book, debits):
        return None, "book"
    total = filled + size
    if not rules.size(total):
        return None, "minimum"
    try:
        fill = execute(hedge, route.hedge_book, "BUY", total, cap, debits, strict=True)
    except LevelLimit:
        return None, "depth"
    if fill.depth_limited:
        return None, "depth"
    try:
        maker_fee = paid + fees.quote(route.book, "BUY", Role.MAKER, ((price, size),))
        hedge_fee = fees.quote(route.hedge_book, "BUY", Role.TAKER, fill.taken)
    except FeeUnavailable:
        return None, "fee"
    last = fill.taken[-1][0]
    if cap is None:
        cap = rules.limit("BUY", last + SLIP["primary"])
        if cap is None or cap < last:
            return None, "grid"
        if not rules.notional(cap, total):
            return None, "minimum"
    cost = fill.cost * PRODUCT
    margin = (total * PAYOUT - total * price * PRODUCT - cost - maker_fee - hedge_fee
              - total * HURDLE * PRODUCT)
    if margin < 0:
        return None, "margin"
    return Quote(route, price, size, fill.taken[0][0], last, cap, cost, maker_fee, hedge_fee, margin), "ok"


def admit(route, size, maker, hedge, debits, fees, maker_rules, hedge_rules):
    """Screen a new post-only BUY at the displayed native best bid: (Quote or None, reason).

    Reasons are §7 names: ok, route, book, minimum, depth, fee, grid, margin.
    ``maker`` and ``hedge`` are the route's pairs. Freshness, delay, limits and
    occupancy stay with the caller.
    """
    if route is None:
        return None, "route"
    if not maker.healthy or (price := best(maker, route.book, "SELL")) is None:
        return None, "book"
    if (maker_rules.size(size, "maker") != size or hedge_rules.size(size) != size
            or not maker_rules.notional(price, size)):
        return None, "minimum"
    return _cover(route, price, size, maker, hedge, debits, fees, hedge_rules, None, 0, 0)


def recheck(quote, size, maker, hedge, debits, fees, hedge_rules, *, filled=0, paid=0):
    """Recheck a live quote at its own price and original primary cap.

    ``size`` is the unfilled remainder; ``filled`` the unhedged units already
    bought from this order and ``paid`` their maker fees. The hedge covers both.
    """
    return _cover(quote.route, quote.price, size, maker, hedge, debits, fees, hedge_rules,
                  quote.cap, filled, paid)


# -- exits ---------------------------------------------------------------------------

def stage_limit(quote, stage, side, rules):
    """Legal limit for a §3 stage: hedge with BUY, local sale with SELL, or None."""
    if (stage, side) in (("primary", "BUY"), ("retry", "BUY")):
        target = quote.last + SLIP[stage]
    elif stage == "final":
        target = U - quote.price + SLIP[stage] if side == "BUY" else quote.price - SLIP[stage]
    elif stage == "flatten":
        target = U - 1 if side == "BUY" else 1
    else:
        raise ValueError("unknown stage")
    return rules.limit(side, target)


@dataclass(frozen=True, slots=True)
class Exit:
    """The cheaper flatten order, and both costs of buying Y for ``common`` units."""

    kind: str  # local or hedge
    book: tuple[str, str]
    side: str
    size: int
    limit: int
    common: int
    local_cost: int | None
    hedge_cost: int | None


def _candidate(pair, book, side, quantity, debits, rules):
    size, limit = rules.size(quantity), rules.limit(side, U - 1 if side == "BUY" else 1)
    if not pair.healthy or not size or limit is None or not rules.notional(limit, size):
        return None
    fill = execute(pair, book, side, size, limit, debits)
    return (size, limit, fill.filled_atoms) if fill.filled_atoms else None


def flatten(route, quantity, maker, hedge, debits, fees, maker_rules, hedge_rules,
            *, local=True, remote=True):
    """Choose between selling X locally and buying Y, or None when neither can trade.

    Each order may fill partly, so costs are compared on the size both would
    fill. Selling X for R costs the same as buying Y at one minus R; both sides
    include fees and local wins ties. ``local`` and ``remote`` let the caller
    rule a route out (own orders, cash, inventory).
    """
    plans = {"local": (maker, route.book, "SELL", maker_rules, local),
             "hedge": (hedge, route.hedge_book, "BUY", hedge_rules, remote)}
    found = {}
    for kind, (pair, book, side, rules, allowed) in plans.items():
        if allowed and (order := _candidate(pair, book, side, quantity, debits, rules)):
            found[kind] = order
    if not found:
        return None
    # Kalshi cannot price less than .01, so compare on that grid.
    grid = Q // 100
    common = min(filled for _, _, filled in found.values()) // grid * grid
    costs = dict.fromkeys(plans)
    for kind, (size, limit, _) in tuple(found.items()):
        if not common:
            break
        pair, book, side = plans[kind][:3]
        fill: Fill = execute(pair, book, side, common, limit, debits)
        gross = fill.cost * PRODUCT
        try:
            fee = fees.quote(book, side, Role.TAKER, fill.taken)
        except FeeUnavailable:
            del found[kind]
            continue
        costs[kind] = (common * PAYOUT - gross if side == "SELL" else gross) + fee
    if not found:
        return None
    if common:
        kind = min(found, key=lambda k: (costs[k], k != "local"))
    else:  # one side shows under .01: take the one that can fill more
        kind = max(found, key=lambda k: (found[k][2], k == "local"))
    book, side = plans[kind][1:3]
    return Exit(kind, book, side, *found[kind][:2], common, costs["local"], costs["hedge"])
