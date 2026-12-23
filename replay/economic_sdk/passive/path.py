"""One path: its own orders, slots, latency and queues against shared public markets."""

from collections import defaultdict
from dataclasses import dataclass, field

from replay.streams.protocol import require

from .books import project
from .flow import SECOND, UNIT, Queue, zeros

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


@dataclass(frozen=True, slots=True)
class Event:
    """What one path hears about one of its orders, in native book terms."""

    kind: str  # rest, reject, cancel, expire, censor or fill
    time: int
    order: Place
    qty: int  # Filled now for a fill, otherwise still unfilled.
    remaining: int
    flags: tuple[str, ...]
    reason: str | None = None  # Why a reject, censor or recovery cancel happened.
    mode: str | None = None  # at, through or imputed
    trade: tuple[int, int, int] | None = None
    drop: tuple[int, int, int] | None = None
    mid: int | None = None  # Doubled native midpoint before the earlier evidence.


@dataclass(slots=True, eq=False)
class Order:
    path: object
    command: Place
    market: object
    token: int
    leg: object = field(init=False)
    side: int = field(init=False)
    price: int = field(init=False)
    sign: int = field(init=False)
    queue: Queue = field(init=False)
    live: bool = False
    canceling: bool = False
    rested: int = 0  # Market steps, comparable with Piece.step.
    ended: int = 0
    flags: set = field(default_factory=set)
    states: list = field(default_factory=lambda: [None] * 3)  # Tape ledger fees only.
    indices: list = field(default_factory=zeros)

    def __post_init__(self):
        self.leg = self.market.legs[self.token] if self.market.legs else None
        self.sign = 1 if self.command.side == "BUY" else -1
        self.side, self.price = project(self.token, int(self.sign < 0), self.command.price)
        self.queue = Queue(self.command.qty, self.path.variants)

    def crosses(self, opposite):
        return opposite is not None and (self.price <= opposite if self.side else self.price >= opposite)

    def reaches(self, price):
        return price >= self.price if self.side else price <= self.price


class Path:
    ORDER_COST = 4096  # Charged from the decision until W after the order stops resting.

    def __init__(self, run, label, variants, latency, listen=None):
        self.run, self.label, self.variants, self.listen = run, label, variants, listen
        self.latency = latency
        self.orders = {}  # Live and in-flight, by placement ID.
        self.slots = {}  # (market, economic side) -> the one order allowed there.
        self.last_id = 0
        self.incomplete = False
        self.coverage = defaultdict(lambda: {
            name: [0] * len(variants)
            for name in ("filled", "imputed", "missed", "flagged_orders", "flagged_qty")})

    # -- commands --------------------------------------------------------------------
    def place(self, book, side, price, qty, expiry_ns=None):
        """Queue a post-only order for this time's decision phase and return its ID."""
        command = Place(self.run.now, self.last_id + 1, book, side, price, qty, expiry_ns)
        self.check(command)
        return self._send(command, self._place)

    def cancel(self, target):
        """Queue a cancel of an order that has arrived. A finished order is a no-op."""
        require(type(target) is int and 0 < target <= self.last_id, "passive cancel target")
        return self._send(Cancel(self.run.now, self.last_id + 1, target), self._cancel)

    def _send(self, command, decide):
        self.run.decide(decide, command)
        self.last_id = command.id
        return command.id

    def check(self, cmd):
        require(cmd.book in self.run.lookup and cmd.side in ("BUY", "SELL")
                and type(cmd.price) is int and 0 < cmd.price < UNIT
                and type(cmd.qty) is int and 0 < cmd.qty < 2**64
                and (cmd.expiry_ns is None or type(cmd.expiry_ns) is int
                     and self.run.now < cmd.expiry_ns < 2**64), "passive placement")

    def _place(self, cmd):
        run = self.run
        market, token = run.lookup[cmd.book]
        order = Order(self, cmd, market, token)
        slot = market.name, order.side
        reason = "occupied" if slot in self.slots else market.validate(order)
        if reason:
            order.flags.add(reason)
            self.tell(order, "reject", reason)
            return
        run.budget.charge(self.ORDER_COST)
        self.orders[cmd.id] = self.slots[slot] = order
        market.held[order] = None
        self.reserve(order, order.queue.remaining())
        if cmd.expiry_ns is not None:
            run.order_timer(cmd.expiry_ns, "expire", order, cmd.id)
        run.order_timer(run.now + self.latency[market.venue][0], "rest", order, cmd.id)

    def _cancel(self, cmd):
        order = self.orders.get(cmd.target)
        if order is None:
            return
        # A frozen order may look unarrived. Recovery owns it either way.
        require((order.live or order.market.broken is not None) and not order.canceling,
                "passive cancel time")
        order.canceling = True
        self.tell(order, "cancel_pending")
        self.run.order_timer(self.run.now + self.latency[order.market.venue][1], "cancel", order, cmd.id)

    def due(self, order, action):
        if self.orders.get(order.command.id) is not order or order.market.broken is not None:
            return  # Finished, or frozen: recovery owns every action in flight.
        if action == "rest":
            self.arrive(order)
        else:
            self.end(order, action)

    # -- lifecycle -------------------------------------------------------------------
    def arrive(self, order):
        market = order.market
        reason = market.validate(order)
        other = self.slots.get((market.name, 1 - order.side))
        if not reason and order.crosses(market.pair.top[1 - order.side]):
            reason = "cross"
        if not reason and other and other.live and order.crosses(other.price):
            reason = "self_cross"
        if reason:
            self.end(order, "reject", reason)
            return
        depth = market.pair.depth(order.side, order.price)
        order.queue.ahead = [depth] * len(self.variants)
        market.rest(order)
        if order.command.qty * 20 > depth:
            order.flags.add("depth_limit")
        if order.command.qty * 100 > market.linker.flow[order.side]:
            order.flags.add("flow_limit")
        if self.run.now - market.since < 60 * SECOND:
            order.flags.add("short_history")
        self.tell(order, "rest")

    def service(self, order, price, mid, trade, drop, qty):
        through = price != order.price
        before = order.queue.ahead.copy()
        increments = order.queue.serve(qty, through)
        if not any(increments):
            return
        if trade.credited is None:
            trade.credited = {}
        credited = trade.credited.setdefault(self, [0] * len(self.variants))
        for i, inc in enumerate(increments):
            credited[i] += inc
            require(credited[i] <= trade.qty, "passive print spent twice")
            if credited[i] * 20 > trade.qty:
                order.flags.add("print_limit")
        if order.market.pair.pm and any(0 < x < 10_000 for x in order.queue.remaining()):
            order.flags.add("dust")
        self.fill(order, increments, "through" if through else "at", mid, before, trade, drop, qty)

    def impute(self, order):
        increments = order.queue.remaining()
        order.queue.filled = [order.queue.size] * len(self.variants)
        self.fill(order, increments, "imputed", None, [None] * len(self.variants))

    def fill(self, order, increments, mode, mid, before, trade=None, drop=None, qty=None):
        filled = order.queue.filled
        require(0 <= filled[0] and filled == sorted(filled) and filled[-1] <= order.queue.size,
                "passive prefix order")
        stats = self.coverage[order.market.name]
        for i, inc in enumerate(increments):
            stats["filled"][i] += inc
            if mode == "imputed":
                stats["imputed"][i] += inc
        if order.token and mid is not None:
            mid = 2 * UNIT - mid
        self.filled(order, increments, mode, mid, before, trade, drop, qty)
        if filled[0] == order.queue.size:
            self.end(order, "full")

    def miss(self, order, reason, price, size):
        """A bounded evidence gap. It can hide at most this much and is never applied."""
        possible = order.queue.reach(size, price != order.price)
        if any(possible):
            missed = self.coverage[order.market.name]["missed"]
            for i, qty in enumerate(possible):
                missed[i] += qty
            self.incident(order, reason, possible)

    def book_cross(self, order):
        if "book_cross" not in order.flags:
            order.flags.add("book_cross")
            self.incident(order, "book_cross")

    def end(self, order, event, reason=None):
        remaining = order.queue.remaining()
        if reason:
            order.flags.add(reason)
        if event == "censor" and any(remaining):
            self.unknown(order, reason, remaining)
        del self.slots[order.market.name, order.side]
        del self.orders[order.command.id]
        self.reserve(order, [-q for q in remaining])
        if order.flags & STRESS:
            stats = self.coverage[order.market.name]
            for i, filled in enumerate(order.queue.filled):
                if order.live or filled:
                    stats["flagged_orders"][i] += 1
                    stats["flagged_qty"][i] += filled
        order.market.leave(order)
        if event != "full":
            self.tell(order, event, reason)

    # -- outlets, replaced by the frozen-tape recorder -------------------------------
    def tell(self, order, event, reason=None):
        if self.listen and event != "cancel_pending":
            left, = order.queue.remaining()
            self.listen(Event(event, self.run.now, order.command, left, left,
                              tuple(sorted(order.flags)), reason))

    def filled(self, order, increments, mode, mid, before, trade, drop, qty):
        if self.listen:
            self.listen(Event("fill", self.run.now, order.command, *increments, *order.queue.remaining(),
                              tuple(sorted(order.flags)), None, mode, trade.ref if trade else None,
                              drop.ref if drop else None, mid))

    def unknown(self, order, reason, possible):
        self.incomplete = True

    def incident(self, order, reason, possible=None):
        pass

    def reserve(self, order, quantities):
        pass
