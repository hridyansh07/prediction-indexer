"""Reservations, hard limits and the loss stop for one path of one event (spec §4).

Integers only: quantity 10^-6, price 10^-4, money 10^-18. Every rest, pending
cancel, flight and lot is held in exactly one place and leaves it only on a known
result. ``entry``/``reduce`` may refuse an order (a block, returned as a reason).
Nothing refuses a fill: exceeding a limit afterwards is a breach in ``events``.
"""

from collections import Counter
from dataclasses import dataclass
import hashlib
import json
from operator import add

from replay.streams.protocol import require

QTY, PRICE, MONEY = 10**6, 10**4, 10**18
UNIT = MONEY // QTY  # payout of one quantity atom
CASH = MONEY // QTY // PRICE  # one quantity atom at one price atom
SECOND = 10**9
VENUES = ("kalshi", "polymarket")
FAMILIES = ("moneyline", "spread", "total")

ORDER_QTY, MARKET_QTY, EVENT_QTY = 10 * QTY, 20 * QTY, 40 * QTY
HARD_LOSS, STOP_LOSS = 30 * MONEY, 15 * MONEY
CAPITAL = 1000 * MONEY
HARD_AGE = 5 * SECOND


def ceil_div(a, b):
    return -(-a // b)


@dataclass(frozen=True, slots=True)
class FeeBound:
    """Prospective platform bound: q·coefficient/4 + per contract + per level."""

    coefficient: int = 0  # 10^-4, so .0175 is 175
    contract: int = 0  # money per whole contract, count rounded up
    level: int = 0  # money per possible taker level

    def of(self, qty, levels=1):
        if not qty:
            return 0
        return (qty * self.coefficient * (CASH // 4) + ceil_div(qty, QTY) * self.contract
                + levels * self.level)


KALSHI_TAKER = FeeBound(700, MONEY // 100)
KALSHI_MAKER = FeeBound(175, MONEY // 100)
KALSHI_MAKER_FREE = FeeBound(0, MONEY // 100)  # balance rounding can still charge
PM_TAKER = FeeBound(500, 0, MONEY // 10**5)
PM_MAKER = FeeBound()


@dataclass(frozen=True, slots=True, eq=False)
class Leg:
    venue: str
    market: str
    book: tuple
    claim: str
    family: str
    win: tuple  # indices of outcome classes paying one
    bits: int

    @property
    def id(self):
        return self.market, self.book, self.claim


class Outcomes:
    """Immutable legs of one event, shared by every path.

    Keys no leg tells apart always have equal value, so vectors hold one entry per
    class. Classes are ordered by first key, which preserves "first minimizing key".
    ``legs`` yields (venue, market, book, claim, family, winning keys), all scopes.
    """

    def __init__(self, keys, legs):
        self.keys = tuple(keys)
        rows = sorted(((v, m, b, c, f, frozenset(w)) for v, m, b, c, f, w in legs),
                      key=lambda r: r[1:4])
        require(self.keys and len(set(self.keys)) == len(self.keys), "outcome keys")
        require(len({r[1:4] for r in rows}) == len(rows), "duplicate leg")
        universe, classes, self.of_key = set(self.keys), {}, []
        for venue, _, _, _, family, wins in rows:
            require(venue in VENUES and family in FAMILIES and wins <= universe, "leg")
        for key in self.keys:
            signature = tuple(key in r[5] for r in rows)
            self.of_key.append(classes.setdefault(signature, len(classes)))
        self.first = tuple(self.keys[self.of_key.index(i)] for i in range(len(classes)))
        self.size, self.all = len(classes), (1 << len(classes)) - 1
        self.legs = {}
        for n, (venue, market, book, claim, family, _) in enumerate(rows):
            win = tuple(i for signature, i in classes.items() if signature[n])
            self.legs[market, book, claim] = Leg(
                venue, market, book, claim, family, win, sum(1 << i for i in win))
        self.masks_sha256 = hashlib.sha256(json.dumps(
            [self.keys, [[v, m, b, c, f, [k for k in self.keys if k in w]]
                         for v, m, b, c, f, w in rows]], separators=(",", ":")).encode()).hexdigest()

    def leg(self, market, book, claim):
        return self.legs[market, book, claim]

    def complement(self, a, b):
        return a.bits ^ b.bits == self.all


class Vector:
    """Value per outcome class, split into a common base and win-only payouts."""

    __slots__ = "base", "win"

    def __init__(self, size):
        self.base, self.win = 0, [0] * size

    def add(self, leg, base, win=0):
        self.base += base
        if win:
            values = self.win
            for i in leg.win:
                values[i] += win

    def floor(self):
        return self.base + min(self.win)


def split(lots, filled):
    """Allocate ``filled`` over [(lot, qty)] first in, first out."""
    result = []
    for lot, qty in lots:
        take = min(qty, filled)
        filled -= take
        result.append((lot, take))
    require(filled == 0, "fill exceeds request")
    return result


@dataclass(slots=True)
class Rest:
    leg: Leg
    price: int
    qty: int
    bound: FeeBound
    reserved_fee: int
    hedge_venue: str
    hold: int
    paid: int = 0
    cancelling: bool = False


@dataclass(slots=True)
class Lot:
    leg: Leg
    price: int
    qty: int
    hedge_venue: str
    hold: int
    held: int  # units the hold still covers; fewer than qty while a hedge flies
    due: int | None
    fresh: bool = True
    committed: int = 0


@dataclass(slots=True)
class Flight:
    leg: Leg
    side: str
    limit: int
    qty: int
    fee: int
    cash: int
    lots: tuple  # (lot id, qty, hold moved into this reservation)


class Risk:
    """``events`` holds stop and breach rows, ``blocks[family][reason]`` all refusals and
    ``hedge_blocks`` those of hedges and exits among them.

    ``capital[venue]`` lists [t_ns, high, end] of capital in use, one entry per
    changed timestamp, for ``concurrent_peak``.
    """

    def __init__(self, outcomes):
        self.outcomes = outcomes
        self.values = Vector(outcomes.size)  # filled, net of charged fees
        self.locked = Vector(outcomes.size)  # the same without fresh lots' gross
        self.open = Vector(outcomes.size)  # adverse-only impact of pending orders
        self.rests, self.flights, self.lots = {}, {}, {}
        self.market_qty, self.event_qty = Counter(), 0
        self.used = dict.fromkeys(VENUES, 0)
        self.capital = {v: [] for v in VENUES}
        self.peak_capital = dict.fromkeys(VENUES, 0)
        self.peak_loss = self.peak_stress = 0
        self.stopped = None
        self.events, self.active = [], set()
        self.blocks = {f: Counter() for f in FAMILIES}
        self.hedge_blocks = {f: Counter() for f in FAMILIES}
        self.overruns = Counter()

    # --- state ---

    def loss(self):
        return max(0, -self.values.floor())

    def locked_loss(self):
        return max(0, -self.locked.floor())

    def stress(self):
        both = min(map(add, self.values.win, self.open.win))
        return max(0, -(self.values.base + self.open.base + both))

    def halted(self):
        """Why new entry is refused now; also cancels rests. None when clear."""
        if self.stopped:
            return "stop"
        if self.loss() >= STOP_LOSS:
            return "loss"
        return next((reason for reason, _ in sorted(self.active)), None)

    def next_ns(self):
        """When ``advance`` is next needed; schedule it even in silence."""
        return min((x.due for x in self.lots.values() if x.fresh and x.due is not None), default=None)

    def available(self, lot):
        return self.lots[lot].qty - self.lots[lot].committed if lot in self.lots else 0

    # --- entry orders ---

    def entry(self, id, now, leg, price, qty, bound, hedge_venue, hedge_cap, hedge_bound,
              hedge_levels=20):
        """Reserve one maker BUY and its hedge cash at the retry cap, or return a block."""
        require(id not in self.rests and qty > 0 and 0 < price < PRICE and 0 < hedge_cap < PRICE
                and hedge_venue in VENUES and hedge_venue != leg.venue, "maker reservation")
        fee = bound.of(qty)
        hold = qty * hedge_cap * CASH + hedge_bound.of(qty, hedge_levels)
        cost = qty * price * CASH
        reason = self.halted()
        if reason is None and (qty > ORDER_QTY or self.market_qty[leg.market] + qty > MARKET_QTY
                               or self.event_qty + qty > EVENT_QTY):
            reason = "quantity"
        if reason is None and (self.used[leg.venue] + cost + fee > CAPITAL
                               or self.used[hedge_venue] + hold > CAPITAL):
            reason = "capital"
        if reason is None:
            self.open.add(leg, -cost - fee, cost)  # a win only cancels the cost
            if self.stress() > HARD_LOSS:
                self.open.add(leg, cost + fee, -cost)
                reason = "loss"
        if reason:
            self.block(leg.family, reason)
            return reason
        self.rests[id] = Rest(leg, price, qty, bound, fee, hedge_venue, hold)
        self._quantity(leg.market, qty)
        self._use(now, {leg.venue: cost + fee, hedge_venue: hold})
        self._recheck(now, leg.market, None)
        return None

    def request_cancel(self, id):
        """A request frees nothing: the order can still fill until it terminates."""
        self.rests[id].cancelling = True

    def terminate(self, id, now):
        """Known cancellation, rejection or expiry of whatever remains."""
        rest = self.rests.pop(id)
        self._rest_open(rest, -1)
        self._quantity(rest.leg.market, -rest.qty)
        self._use(now, {rest.leg.venue: -rest.qty * rest.price * CASH - rest.bound.of(rest.qty),
                        rest.hedge_venue: -rest.hold})
        self._recheck(now, rest.leg.market, None)

    def maker_fill(self, id, now, lot, qty, fee):
        """Turn reserved units into lot ``lot``; the order leaves when nothing remains."""
        rest = self.rests[id]
        require(0 < qty <= rest.qty and lot not in self.lots, "maker fill")
        cost, before = qty * rest.price * CASH, rest.bound.of(rest.qty)
        self._rest_open(rest, -1)
        hold = ceil_div(rest.hold * qty, rest.qty)  # round the lot's share up
        rest.hold -= hold
        rest.qty -= qty
        self._rest_open(rest, 1)
        self._charge(rest, fee, rest.reserved_fee)
        self.values.add(rest.leg, -cost - fee, qty * UNIT)
        self.locked.add(rest.leg, -fee)  # a paid fee is locked at once
        self.lots[lot] = Lot(rest.leg, rest.price, qty, rest.hedge_venue, hold, qty, now + HARD_AGE)
        self._use(now, {rest.leg.venue: fee + rest.bound.of(rest.qty) - before})
        if not rest.qty:
            del self.rests[id]
        self._recheck(now, rest.leg.market, lot)

    # --- risk-reducing orders ---

    def reduce(self, id, now, leg, limit, lots, bound, levels=20):
        """Reserve an IOC for [(lot, qty)] FIFO: SELL when ``leg`` is the lots' own, else BUY.

        Only cash can refuse it: stops, loss and quantity never prevent risk reduction.
        """
        rows = [(self.lots[lot], qty) for lot, qty in lots]
        require(id not in self.flights and rows and 0 < limit < PRICE
                and len({lot for lot, _ in lots}) == len(lots), "flight")
        own = rows[0][0].leg
        require(all(x.leg is own and 0 < qty <= x.qty - x.committed for x, qty in rows),
                "units already committed")
        sell, qty = leg is own, sum(q for _, q in rows)
        require(sell or self.outcomes.complement(leg, own) and leg.venue == rows[0][0].hedge_venue,
                "hedge route")
        fee = bound.of(qty, levels)
        cash = fee + (0 if sell else qty * limit * CASH)
        # A buy replaces the hold on its own units; round what the lot keeps up.
        moved = [0 if sell else x.hold * q // x.held for x, q in rows]
        if self.used[leg.venue] - sum(moved) + cash > CAPITAL:
            self.block(own.family, "capital", hedge=True)
            return "capital"
        for (x, q), hold in zip(rows, moved):
            x.committed += q
            x.hold -= hold
            if not sell:
                x.held -= q
        flight = Flight(leg, "SELL" if sell else "BUY", limit, qty, fee, cash,
                        tuple((lot, q, hold) for (lot, q), hold in zip(lots, moved)))
        self.flights[id] = flight
        self._flight_open(flight, 1)
        self._use(now, {leg.venue: cash - sum(moved)})
        self._recheck(now, own.market, lots[0][0])
        return None

    def result(self, id, now, taken):
        """Known result with ``taken`` [(price, qty, fee)] per level; empty is a miss.

        Never call it for an unknown execution: its reservation then stays to the end.
        """
        flight = self.flights.pop(id)
        sell = flight.side == "SELL"
        require(all(q > 0 and fee >= 0 and (p >= flight.limit if sell else p <= flight.limit)
                    for p, q, fee in taken), "taken levels")
        gross = sum(p * q for p, q, _ in taken) * CASH
        fee = sum(f for *_, f in taken)
        shares = split([(lot, q) for lot, q, _ in flight.lots], sum(q for _, q, _ in taken))
        self._flight_open(flight, -1)
        own, restored = self.lots[flight.lots[0][0]].leg, 0
        for (lot, asked, hold), (_, qty) in zip(flight.lots, shares):
            x = self.lots[lot]
            x.committed -= asked
            x.qty -= qty
            if sell:  # sold units no longer need hedge cash
                keep = ceil_div(x.hold * (x.held - qty), x.held)
                self._use(now, {x.hedge_venue: keep - x.hold})
                x.hold, x.held = keep, x.held - qty
            else:
                back = ceil_div(hold * (asked - qty), asked)
                x.hold += back
                x.held += asked - qty
                restored += back
            if x.fresh and qty:  # resolved units join the locked results
                self.locked.add(own, -qty * x.price * CASH, qty * UNIT)
            self._quantity(own.market, -qty)
            if not x.qty:
                require(x.hold == 0, "resolved lot still holds cash")
                del self.lots[lot]
        cash, units = (gross - fee, -1) if sell else (-gross - fee, 1)
        for vector in (self.values, self.locked):
            vector.add(flight.leg, cash, units * sum(q for _, q in shares) * UNIT)
        if fee > flight.fee:
            self.overruns[own.family] += 1
        self._use(now, {flight.leg.venue: restored - cash - flight.cash})
        self._recheck(now, own.market, flight.lots[0][0])

    # --- time ---

    def advance(self, now):
        """Apply hard ages due by ``now``. Call after the arrivals of that timestamp."""
        self._age(now)
        self._recheck(now, None, None)

    def rearm(self, lot, due):
        """Capture break: None suspends the hard clock, recovery restarts it at ``due``."""
        self.lots[lot].due = due

    def latch(self, now, reason, market=None, lot=None, observed=None, limit=None):
        """Stop entry for the rest of the event, once."""
        if self.stopped is None:
            self.stopped = reason
            self._event("stop", now, market, lot, reason, observed, limit)

    def block(self, family, reason, *, hedge=False):
        self.blocks[family][reason] += 1
        if hedge:
            self.hedge_blocks[family][reason] += 1

    # --- internals ---

    def _rest_open(self, rest, sign):
        cost = sign * rest.qty * rest.price * CASH
        self.open.add(rest.leg, -cost - sign * rest.bound.of(rest.qty), cost)

    def _flight_open(self, flight, sign):
        qty, fee = sign * flight.qty, sign * flight.fee
        if flight.side == "BUY":
            cost = qty * flight.limit * CASH
            self.open.add(flight.leg, -cost - fee, cost)
        else:  # selling a winner below its payout costs the difference
            self.open.add(flight.leg, -fee, -qty * (PRICE - flight.limit) * CASH)

    def _charge(self, rest, fee, reserved):
        require(fee >= 0, "fee")
        if rest.paid <= reserved < rest.paid + fee:  # once per order
            self.overruns[rest.leg.family] += 1
        rest.paid += fee

    def _quantity(self, market, delta):
        self.market_qty[market] += delta
        self.event_qty += delta

    def _use(self, now, deltas):
        for venue, delta in deltas.items():
            if not delta:
                continue
            used = self.used[venue] = self.used[venue] + delta
            log = self.capital[venue]
            if log and log[-1][0] == now:
                log[-1][1:] = max(log[-1][1], used), used
            else:
                require(not log or log[-1][0] < now, "capital time")
                log.append([now, used, used])
            self.peak_capital[venue] = max(self.peak_capital[venue], used)

    def _age(self, cutoff):
        for x in self.lots.values():
            if x.fresh and x.due is not None and x.due <= cutoff:
                x.fresh = False
                self.locked.add(x.leg, -x.qty * x.price * CASH, x.qty * UNIT)

    def _event(self, kind, now, market, lot, reason, observed, limit):
        self.events.append(dict(kind=kind, t_ns=now, market=market, lot=lot, reason=reason,
                                observed=observed, limit=limit))

    def _recheck(self, now, market, lot):
        self._age(now - 1)  # strictly older lots only; exact ages wait for advance()
        loss, stress = self.loss(), self.stress()
        self.peak_loss = max(self.peak_loss, loss)
        self.peak_stress = max(self.peak_stress, stress)
        checks = [("loss", None, max(loss, stress), HARD_LOSS),
                  ("quantity", None, self.event_qty, EVENT_QTY)]
        checks += [("capital", v, self.used[v], CAPITAL) for v in VENUES]
        if market is not None:
            checks.append(("quantity", market, self.market_qty[market], MARKET_QTY))
        for reason, where, observed, limit in checks:
            key = reason, where or ""
            if observed <= limit:
                self.active.discard(key)
            elif key not in self.active:
                self.active.add(key)
                self._event("breach", now, market, lot, reason, observed, limit)
        locked = self.locked_loss()
        if locked >= STOP_LOSS:
            self.latch(now, "loss", None, None, locked, STOP_LOSS)


def concurrent_peak(logs):
    """Peak summed use of one venue over events, from their ``Risk.capital[venue]``.

    Events changing at the same timestamp count at their high within it, so the
    result never understates and does not depend on event order.
    """
    changes = {}
    for event, log in enumerate(logs):
        for now, high, end in log:
            changes.setdefault(now, []).append((event, high, end))
    ends, total, peak = {}, 0, 0
    for now in sorted(changes):
        rows = changes[now]
        others = total - sum(ends.get(event, 0) for event, *_ in rows)
        # The value before the change also held at this timestamp.
        peak = max(peak, others + sum(max(high, ends.get(event, 0)) for event, high, _ in rows))
        for event, _, end in rows:
            total += end - ends.get(event, 0)
            ends[event] = end
    return peak
