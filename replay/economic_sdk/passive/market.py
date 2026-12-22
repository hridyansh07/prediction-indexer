"""The two economic order slots of one binary market, across prepared scopes."""

from dataclasses import dataclass, field

from replay.streams.protocol import require

from .books import project
from .flow import SECOND, UNIT, Linker, Piece, Queue, zeros
from .ledger import HORIZONS, Mark, mark_totals

STRESS = {"short_history", "dust", "flow_limit", "depth_limit", "print_limit", "book_cross"}


@dataclass(frozen=True, slots=True)
class Place:
    time: int
    id: int
    book: tuple[str, str]
    side: str
    price: int
    qty: int
    expiry_ns: int | None = None


@dataclass(frozen=True, slots=True)
class Cancel:
    time: int
    id: int
    target: int


@dataclass(slots=True, eq=False)
class Order:
    command: Place
    token: int
    leg: object
    side: int = field(init=False)
    price: int = field(init=False)
    sign: int = field(init=False)
    queue: Queue = field(init=False)
    live: bool = False
    flags: set = field(default_factory=set)
    states: list = field(default_factory=lambda: [None] * 3)
    indices: list = field(default_factory=zeros)

    def __post_init__(self):
        self.sign = 1 if self.command.side == "BUY" else -1
        self.side, self.price = project(self.token, int(self.sign < 0), self.command.price)
        self.queue = Queue(self.command.qty, zeros())

    def remaining(self):
        return [self.queue.size - f for f in self.queue.filled]

    def crosses(self, opposite):
        return opposite is not None and (self.price <= opposite if self.side else self.price >= opposite)

    def eligible(self, price):
        return self.live and (price >= self.price if self.side else price <= self.price)


class Market:
    def __init__(self, run, name, pair):
        self.run, self.name, self.pair = run, name, pair
        self.slots = {}
        self.legs = self.rule = self.broken = self.since = None
        self.exclusion = "departure"
        self.marks = {}
        self.totals = mark_totals()
        self.stats = dict.fromkeys(("prints", "drops", "linked", "unmatched", "cancel_proxy",
                                    "unclocked", "censored_print", "censored_drop", "skipped",
                                    "ambiguous", "bad_ns"), 0)
        self.stats.update(filled=zeros(), imputed=zeros(), flagged_orders=zeros(), flagged_qty=zeros())
        self.linker = Linker(self.stats, run.evidence_timer, self.service, self.uncertain)

    def incident(self, reason, order=None, possible=None, start=None):
        now = self.run.now
        self.run.emit("incident", market=self.name, id=order.command.id if order else None,
                      reason=reason, from_ns=now if start is None else start, until_ns=now,
                      possible=possible)

    def unknown(self, order, reason, limit=None):
        possible = order.remaining()
        if limit is not None:
            possible = [min(limit, q) for q in possible]
        if any(possible):
            for path, qty in zip(order.leg.portfolios, possible):
                path.incomplete |= bool(qty)
            self.incident(reason, order, possible)

    def uncertain(self, piece, reason, size):
        if piece.order is not None:
            self.unknown(piece.order, reason, size)

    def status(self, order, event):
        left = order.remaining()
        self.run.emit("order", id=order.command.id, event=[event if q else "noop" for q in left],
                      remaining=left, ahead=[a if order.live and q else None
                                             for a, q in zip(order.queue.ahead, left)],
                      flags=sorted(order.flags))

    def end(self, order, event, reason=None):
        if reason:
            order.flags.add(reason)
        if event == "censor":
            self.unknown(order, reason)
        del self.slots[order.side]
        del self.run.active[order.command.id]
        for i, (path, qty) in enumerate(zip(order.leg.portfolios, order.remaining())):
            path.reserve(order, -qty)
            if (order.live or order.queue.filled[i]) and order.flags & STRESS:
                self.stats["flagged_orders"][i] += 1
                self.stats["flagged_qty"][i] += order.queue.filled[i]
        order.live = False
        order.states.clear()
        if event != "full":
            self.status(order, event)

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

    def arrive(self, order):
        reason = self.validate(order)
        other = self.slots.get(1 - order.side)
        if not reason and order.crosses(self.pair.top[1 - order.side]):
            reason = "cross"
        if not reason and other and other.live and order.crosses(other.price):
            reason = "self_cross"
        if reason:
            self.end(order, "reject", reason)
            return
        depth = self.pair.depth(order.side, order.price)
        order.queue.ahead = [depth] * 3
        order.live = True
        if order.command.qty * 20 > depth:
            order.flags.add("depth_limit")
        if order.command.qty * 100 > self.linker.flow[order.side]:
            order.flags.add("flow_limit")
        if self.run.now - self.since < 60 * SECOND:
            order.flags.add("short_history")
        self.status(order, "rest")

    def service(self, order, price, mid, trade, drop, qty):
        through = price != order.price
        before = order.queue.ahead.copy()
        increments = order.queue.serve(qty, through)
        if not any(increments):
            return
        for i, inc in enumerate(increments):
            trade.credited[i] += inc
            require(trade.credited[i] <= trade.qty, "passive print spent twice")
            if trade.credited[i] * 20 > trade.qty:
                order.flags.add("print_limit")
        if self.pair.pm and any(0 < x < 10_000 for x in order.remaining()):
            order.flags.add("dust")
        self.fill(order, increments, "through" if through else "at", mid, before, trade, drop, qty)

    def fill(self, order, increments, mode, mid, before, trade=None, drop=None, qty=None):
        p, n, o = order.queue.filled
        require(0 <= p <= n <= o <= order.queue.size, "passive prefix order")
        imputed = mode == "imputed"
        now = self.run.now
        fees = self.run.ledger.fill(order, increments, now, imputed)
        for i, inc in enumerate(increments):
            self.stats["filled"][i] += inc
            if imputed:
                self.stats["imputed"][i] += inc
        row = self.run.emit("fill", id=order.command.id, mode=mode, qty=increments,
                            trade=trade.ref if trade else None, drop=drop.ref if drop else None,
                            print_qty=trade.qty if trade else None, drop_qty=drop.qty if drop else None,
                            slice_qty=qty, before=before, cumulative=order.queue.filled,
                            fee=fees, flags=sorted(order.flags))
        if order.token and mid is not None:
            mid = 2 * UNIT - mid
        deltas = tuple((fee["quote_delta"], fee["position_delta"]) if fee else None for fee in fees)
        mark = Mark(row, order.token, order.sign, order.command.price, increments, deltas, mid)
        for horizon in HORIZONS:
            self.run.mark_timer(now + horizon, self, row, horizon)
            self.marks[row, horizon] = mark
        if p == order.queue.size:
            self.end(order, "full")

    def sample(self, row, horizon, reason=None):
        mark = self.marks.pop((row, horizon), None)
        if mark:
            mark.sample(horizon, None if reason else self.pair.mid(), reason,
                        self.totals[horizon], self.run.emit)

    def interrupt(self, reason):
        self.linker.reset()
        for row, horizon in list(self.marks):
            self.sample(row, horizon, "end" if reason == "event_end" else "break")
        if self.broken is None:
            self.broken = self.run.now, reason
            for order in self.slots.values():
                self.incident(reason, order, order.remaining())

    def close_interval(self):
        start, reason = self.broken
        self.stats["bad_ns"] += self.run.now - start
        if start < self.run.now or self.slots:
            self.incident(reason, start=start)
        self.broken = None
        return self.run.now - start

    def recover(self):
        self.since = self.run.now
        duration = self.close_interval()
        for order in list(self.slots.values()):
            if duration > 10 * SECOND:
                self.end(order, "censor", "recovery")
                continue
            same = self.pair.top[order.side]
            adverse = same is not None and (same > order.price if order.side else same < order.price)
            if adverse or order.crosses(self.pair.top[1 - order.side]):
                remaining = order.remaining()
                order.queue.filled = [order.queue.size] * 3
                self.fill(order, remaining, "imputed", None, [None] * 3)
            else:
                self.end(order, "cancel", "recovery")

    def bind(self, legs, reason="identity_change"):
        self.exclusion = "departure" if reason == "departure" else "UNSUPPORTED_SHAPE"
        if legs is self.legs or (legs and self.legs and all(a is b for a, b in zip(legs, self.legs))):
            return
        if self.legs:
            for order in list(self.slots.values()):
                self.end(order, "censor", reason)
            self.interrupt(reason)
            self.close_interval()
        self.legs = legs
        self.since = self.run.now
        if legs and not self.pair.healthy:
            self.broken = self.run.now, "invalid"

    def stage(self, cut, decisions, events, gated):
        mid = self.pair.mid()
        fault, staged = self.pair.apply(cut, decisions, events, self.stats)
        if not self.legs:
            return ()
        if fault or not self.pair.healthy:
            self.interrupt(fault or "invalid")
        if self.pair.healthy and self.broken is not None:
            self.recover()
        for order in self.slots.values():
            if (self.pair.healthy and order.live and order.crosses(self.pair.top[1 - order.side])
                    and "book_cross" not in order.flags):
                order.flags.add("book_cross")
                self.incident("book_cross", order)
        if not gated:
            return ()
        return [(index, self, mid, side, price, ns, token, qty, depth)
                for index, side, price, ns, token, qty, depth in staged]

    def observe(self, ref, mid, side, price, ns, token, qty, depth):
        order = self.slots.get(side)
        if order and not order.eligible(price):
            order = None
        if side is None:
            for candidate in self.slots.values():
                if candidate.eligible(price):
                    self.unknown(candidate, "unlinked", qty)
        self.linker.observe(side, price, ns, token, Piece(ref, qty, depth, mid, order))
