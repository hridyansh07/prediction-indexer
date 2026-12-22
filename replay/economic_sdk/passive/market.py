"""One binary market's public state, and an index of the path orders it can touch."""

from bisect import bisect_left, bisect_right, insort
from dataclasses import dataclass

from .flow import SECOND, WINDOW, Linker, Piece


@dataclass(frozen=True, slots=True, eq=False)
class Leg:
    """One native book under one effective claim, shared by every path."""

    market: str
    book: tuple[str, str]
    claim: str
    wins: tuple[bool, ...]
    unit: int

    @property
    def identity(self):
        return self.market, self.book, self.claim


class Market:
    def __init__(self, run, name, venue, pair):
        self.run, self.name, self.venue, self.pair = run, name, venue, pair
        self.legs = self.rule = self.broken = self.since = None
        self.exclusion = "departure"
        self.held = {}  # Every path's live and in-flight orders, oldest decision first.
        self.resting = {}, {}  # Per side: price -> live orders.
        self.prices = [], []  # Per side: the sorted keys of resting.
        self.exits = {}  # Orders that stopped resting within the last W.
        self.step = 0  # Counts observed pieces, to order them against rests and exits.
        self.stats = dict.fromkeys(("prints", "drops", "linked", "unmatched", "cancel_proxy",
                                    "unclocked", "censored_print", "censored_drop", "skipped",
                                    "ambiguous", "bad_ns"), 0)
        self.linker = Linker(self.stats, run.evidence_timer, self)

    # -- what a strategy may read ----------------------------------------------------
    @property
    def usable(self):
        return self.legs is not None and self.pair.healthy

    def top(self, book):
        return self.pair.native_top(self.pair.keys.index(book))

    def ladder(self, book, side, count=None):
        return self.pair.ladder(self.pair.keys.index(book), ("bid", "ask").index(side), count)

    # -- order index -----------------------------------------------------------------
    def rest(self, order):
        order.live, order.rested = True, self.step
        levels = self.resting[order.side]
        if order.price not in levels:
            levels[order.price] = []
            insort(self.prices[order.side], order.price)
        levels[order.price].append(order)

    def leave(self, order):
        del self.held[order]
        if not order.live:
            self.run.budget.release(order.path.ORDER_COST)
            return
        order.live, order.ended = False, self.step
        levels, prices = self.resting[order.side], self.prices[order.side]
        levels[order.price].remove(order)
        if not levels[order.price]:
            del levels[order.price]
            del prices[bisect_left(prices, order.price)]
        self.exits[order] = None
        self.run.evidence_timer(self.run.now + WINDOW, self._forget, order)

    def _forget(self, order):
        del self.exits[order]
        self.run.budget.release(order.path.ORDER_COST)

    def reached(self, side, price):
        """Live orders at this price or passed by it."""
        prices = self.prices[side]
        if not prices:
            return ()
        hit = prices[:bisect_right(prices, price)] if side else prices[bisect_left(prices, price):]
        return [order for p in hit for order in self.resting[side][p]]

    def _exited(self, side, price, piece):
        return [o for o in self.exits if o.side == side and o.reaches(price)
                and o.rested < piece.step <= o.ended]

    # -- linker evidence -------------------------------------------------------------
    def linked(self, side, price, first, trade, drop, qty):
        for order in self.reached(side, price):
            if order.rested < first.step:
                order.path.service(order, price, first.mid, trade, drop, qty)
        for order in self._exited(side, price, first):
            order.path.miss(order, "race", price, qty)

    def unlinked(self, side, price, piece, qty):
        for s in (0, 1) if side is None else (side,):
            orders = [o for o in self.reached(s, price) if o.rested < piece.step]
            for order in orders + self._exited(s, price, piece):
                order.path.miss(order, "unlinked", price, qty)

    def mature(self, side, price, piece):
        for order in self.resting[side].get(price, ()):
            if order.rested < piece.step:
                order.queue.mature(piece.depth, piece.qty, piece.remaining)

    # -- validity --------------------------------------------------------------------
    def validate(self, order):
        if not self.legs:
            return self.exclusion
        if not self.pair.healthy:
            return "invalid"
        if not self.rule:
            return "no_rule"
        bands, step, minimum, notional, assumed = self.rule
        if assumed:
            order.flags.add("grid_assumed")
        p, q = order.command.price, order.command.qty
        if not self.pair.depth(order.side, order.price) and not any(
                lo <= p < hi and (p - lo) % tick == 0 for lo, hi, tick in bands):
            return "off_grid"
        if q % step or q < minimum or p * q < notional:
            return "size"
        return None

    def set_rule(self, rule):
        self.rule = rule
        self.run.touch(self)
        for order in list(self.held):
            if order.live and self.broken is None and self.validate(order) == "off_grid":
                order.path.end(order, "censor", "off_grid")

    def interrupt(self, reason):
        self.linker.reset()
        self.run.interrupted(self, reason)
        if self.broken is None:
            self.broken = self.run.now, reason
            for order in self.held:
                order.path.incident(order, reason, order.queue.remaining())

    def close_interval(self):
        start, reason = self.broken
        self.stats["bad_ns"] += self.run.now - start
        if start < self.run.now or self.held:
            self.run.incident(self, reason, start=start)
        self.broken = None
        return self.run.now - start

    def recover(self):
        self.since = self.run.now
        late = self.close_interval() > 10 * SECOND
        for order in list(self.held):
            if late:
                order.path.end(order, "censor", "recovery")
                continue
            same = self.pair.top[order.side]
            adverse = same is not None and (same > order.price if order.side else same < order.price)
            if adverse or order.crosses(self.pair.top[1 - order.side]):
                order.path.impute(order)
            else:
                order.path.end(order, "cancel", "recovery")

    def bind(self, legs, reason="identity_change"):
        self.exclusion = "departure" if reason == "departure" else "UNSUPPORTED_SHAPE"
        if legs is self.legs or (legs and self.legs and all(a is b for a, b in zip(legs, self.legs))):
            return
        self.run.touch(self)
        if self.legs:
            for order in list(self.held):
                order.path.end(order, "censor", reason)
            self.interrupt(reason)
            self.close_interval()
        self.legs = legs
        self.since = self.run.now
        if legs and not self.pair.healthy:
            self.broken = self.run.now, "invalid"

    # -- public cuts -----------------------------------------------------------------
    def stage(self, cut, decisions, events, gated):
        mid = self.pair.mid()
        fault, staged = self.pair.apply(cut, decisions, events, self.stats)
        if not self.legs:
            return ()
        if fault or not self.pair.healthy:
            self.interrupt(fault or "invalid")
        if self.pair.healthy:
            if self.broken is not None:
                self.recover()
            for side in (0, 1):
                if self.prices[side] and self.pair.top[1 - side] is not None:
                    for order in self.reached(side, self.pair.top[1 - side]):
                        order.path.book_cross(order)
        if not gated:
            return ()
        return [(index, self, mid, side, price, ns, token, qty, depth)
                for index, side, price, ns, token, qty, depth in staged]

    def observe(self, ref, mid, side, price, ns, token, qty, depth):
        self.step += 1
        self.linker.observe(side, price, ns, token, Piece(ref, qty, depth, mid, self.step))
