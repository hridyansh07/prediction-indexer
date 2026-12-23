"""Hedged maker policy loop (HEDGED_MAKER_V1 §§2-4): one public tape, sixty paths.

``Board`` owns what every path may share: the passive engine, public views of each
market, taker holds, freshness, current routes and a memo of pure admission results.
``Policy`` is one path. It owns every mutable thing: orders, lots, flights, debits,
timers and stops. ``Output`` turns each path's rows into the §7 files.

All work of a path at one timestamp happens in ``Policy.turn``, which keeps the §2 order.
The engine calls it once every cut at that time is in: from ``commit`` when a market
changed, otherwise from a timer.
"""

from dataclasses import dataclass, field
from pathlib import Path

from replay.economic_intervals import CutClock
from replay.economic_sdk.passive import PassiveEngine
from replay.economic_sdk.passive.path import STRESS
from replay.economic_sdk.retention import required
from replay.fees.domain import Role
from replay.preparation import digest
from replay.streams.protocol import require
from replay.supervisor import write_json_durable

from . import pricing
from .accounting import Ledger, Quoting
from .contract import RUNS, Inputs, manifest_of, run_name, summary_of, unit
from .output import (BASE, DIRECTIONS, HORIZONS, MARKET_TYPES, MS, PATHS, SCENARIOS, SECOND, MakerWriter,
                     quoting_bodies, read_result, reconciler, summary_body)
from .pricing import Debits, FeeOrder, stage_limit
from .risk import (HARD_AGE, KALSHI_MAKER, KALSHI_MAKER_FREE, KALSHI_TAKER, MARKET_QTY, ORDER_QTY, PM_MAKER,
                   PM_TAKER, QTY, Risk)

VARIANTS = dict(zip(PATHS, ("pessimistic", "neutral", "optimistic")))
FRESH = 5 * SECOND
RECOVERY = 10 * SECOND
HEDGE_AGE = 2 * SECOND  # Last primary or retry arrival, and the accumulation timeout.
RETRY = 100 * MS
REJOIN = 500 * MS
WIND_DOWN = 6 * SECOND
MEMO = 200_000
MARK_COST = 256  # retained bytes of one fill waiting for one reading
TAKER = {"kalshi": KALSHI_TAKER, "polymarket": PM_TAKER}
MAKER = {("kalshi", "on"): KALSHI_MAKER, ("kalshi", "off"): KALSHI_MAKER_FREE,
         ("polymarket", "on"): PM_MAKER, ("polymarket", "off"): PM_MAKER}
REJECTS = {"off_grid": "grid", "no_rule": "grid", "size": "minimum", "occupied": "occupied",
           "cross": "miss", "self_cross": "miss"}
CENSORS = {"event_end": "end", "recovery": "recovery", "off_grid": "grid"}  # otherwise the route went


@dataclass(frozen=True, slots=True, eq=False)
class Line:
    """One route with everything about it that never changes."""

    index: int  # §2 placement order: family, market, book
    route: object
    maker: object  # passive Market
    hedge: object
    token: int  # of the hedge book
    leg: object
    hedge_leg: object
    rules: object
    hedge_rules: object


@dataclass(slots=True, eq=False)
class Rest:
    id: int
    line: Line
    quote: object
    left: int
    fee: FeeOrder
    since: int | None = None  # resting from
    reason: str | None = None  # latched cancel
    cancel_due: int | None = None


@dataclass(slots=True, eq=False)
class Exposure:
    """Unhedged units of one maker order. Units not in flight are fresh, again or spent."""

    line: Line
    quote: object
    fresh: int = 0  # no stage yet: new units, partials below the minimum and dust
    paid: int = 0  # maker fees
    again: list = field(default_factory=list)  # [due or None until our own order is gone, stage, qty]
    flat: bool = False  # past the hard age: only flatten
    tick: int | None = None  # next flatten; None while no size is legal
    down: object = None  # the market whose break suspends the hard clock
    since: int = 0  # start of that break


@dataclass(slots=True, eq=False)
class Flight:
    id: int
    exposure: Exposure
    stage: str
    side: str
    market: object
    leg: object
    qty: int
    limit: int
    due: int
    lots: list
    deferred: bool = False


# -- public views --------------------------------------------------------------------

DEAD = None, (None, None)


def view(pair, debits=None):
    """All that admission of one maker order can read from a healthy pair.

    (maker key, hedge key per token): the displayed and effective tops, and for a BUY of
    each token the effective levels covering one order plus the opposite best.
    """
    walks = []
    for token, book in enumerate(pair.keys):
        top = pair.top[1 - token]
        if debits is None and top is not None:
            size = pair.depth(1 - token, top) * (1 if pair.pm else QTY // 100)
            if size >= ORDER_QTY:
                walks.append(((10**4 - top if token else top, ORDER_QTY),))
                continue
        walk, need = [], ORDER_QTY
        for price, size in pricing.levels(pair, book, "BUY", debits):
            walk.append((price, min(size, need)))
            need -= walk[-1][1]
            if not need or len(walk) > pricing.MAX_LEVELS:
                break
        walks.append(tuple(walk))
    best = [walk[0][0] if walk else None for walk in walks]
    return (pair.top, *best), ((walks[0], best[1]), (walks[1], best[0]))


class Marks:
    """Displayed prices 1, 5 and 30 s after each fill, for the record only.

    Its timers run after every cut at their time and read the shared public books. They
    wake no policy, so nothing here can change a decision. Paths that filled on the same
    route at the same time share one reading.
    """

    def __init__(self, board):
        self.board, self.due = board, {}

    def watch(self, now, line, policy, lot):
        for horizon in HORIZONS:
            key = now + horizon, line.index
            if key not in self.due:
                self.due[key] = []
                if key[0] < self.board.end:
                    self.board.engine.timer(key[0], 0, self._read, key, line)
            self.board.engine.budget.charge(MARK_COST)
            self.due[key].append((policy, lot, horizon))

    def _read(self, key, line):
        route = line.route
        self._write(key, *self._top(line.maker, route.book, route.claim),
                    *self._top(line.hedge, route.hedge_book, route.hedge_claim))

    def _top(self, market, book, claim):
        """(bid, ask, reason) displayed for one native book; our own taking is not removed."""
        token, reason = market.pair.keys.index(book), "ok"
        if market.legs is None or market.legs[token].claim != claim:
            reason = "route"
        elif not market.usable:
            reason = "book"
        elif not self.board.fresh(market.venue, self.board.engine.now):
            reason = "stale"
        return (*(market.top(book) if reason == "ok" else (None, None)), reason)

    def _write(self, key, *prices):
        names = "bid ask reason hedge_bid hedge_ask hedge_reason".split()
        waiting = self.due.pop(key)
        self.board.engine.budget.release(MARK_COST * len(waiting))
        for policy, lot, horizon in waiting:
            policy.output.mark(policy, self.board.engine.now, self.board.engine.scope, lot, horizon,
                               dict(zip(names, prices)))

    def finish(self):
        for key in sorted(self.due):
            self._write(key, None, None, "end", None, None, "end")


class Board:
    def __init__(self, inputs, output, *, select=None):
        self.inputs, self.output = inputs, output
        self.engine = PassiveEngine(inputs.prepared, inputs.markets, inputs.passive_rules, commit=self._commit)
        engine, self.end = self.engine, self.engine.clock.end
        self.wind = self.end - WIND_DOWN
        self.views = dict.fromkeys(engine.markets, DEAD)
        self.bases = dict.fromkeys(engine.markets)  # market.since of the last seen anchor
        self.delay = dict.fromkeys(engine.markets)
        self.watch = {name: {} for name in engine.markets}  # debited level -> [displayed, {policy: None}]
        self.hot = {name: {} for name in engine.markets}  # policies with a debited level there
        self.stale = dict.fromkeys(DIRECTIONS["make_pm"])
        self.eligible = False
        self.scope, self.due, self.memo = None, {}, {}
        self.marks = Marks(self)
        self._lines()
        self.policies, self.groups = [], {(d, s): [] for d in DIRECTIONS for s in SCENARIOS}
        for run in RUNS:
            for path in PATHS:
                label = run_name(*run) + "/" + path
                if select is None or label in select:
                    self.policies.append(policy := Policy(self, label, *run, path))
                    self.groups[run[:2]].append(policy)
        for scope in engine.snapshot["scopes"]:
            engine.timer(max(engine.now, int(scope["start_ns"])), 0, self._wake)
        for name, rows in inputs.delays.items():
            for at, delay in rows:
                engine.timer(max(engine.now, at), 0, self._terms, name, delay)
        engine.timer(max(engine.now, self.wind), 0, self._wake_all)

    def _lines(self):
        inputs, markets = self.inputs, self.engine.markets
        routes = {route: None for _, routes, _ in inputs.scopes for route in routes}
        order = sorted(routes, key=lambda r: (r.family, r.market, r.book, r.hedge_market, r.direction))
        for index, r in enumerate(order):
            hedge = markets[r.hedge_market]
            routes[r] = Line(index, r, markets[r.market], hedge, hedge.pair.keys.index(r.hedge_book),
                             inputs.outcomes.leg(r.market, r.book, r.claim),
                             inputs.outcomes.leg(r.hedge_market, r.hedge_book, r.hedge_claim),
                             inputs.rules[r.market], inputs.rules[r.hedge_market])
        self.scoped = [sorted((routes[r] for r in scope), key=lambda x: x.index)
                       for _, scope, _ in inputs.scopes]

    # -- scheduling ------------------------------------------------------------------
    def wake(self, at, policy):
        if at < self.end:
            self.engine.timer(at, 0, self._wake, policy)

    def _wake(self, policy=None):
        if policy is not None:
            self.due.setdefault(policy, [])
        if not self.engine.changed:  # Otherwise ``commit`` follows at this timestamp.
            self._turn(())

    def _wake_all(self):
        self._scan_all()
        self._wake()

    def _scan_all(self):
        """Something every candidate depends on moved: visit them all."""
        for policy in self.policies:
            policy.scan = True
            self.due.setdefault(policy, [])

    def _terms(self, name, delay):
        self.delay[name] = delay
        self._wake_all()

    def _commit(self, now, names):
        self._turn(names)

    def _turn(self, names):
        now = self.engine.now
        if self.engine.scope != self.scope:
            self.scope = self.engine.scope
            self.lines = self.scoped[self.scope]
            self.current = set(self.lines)
            self.touching = {}
            for line in self.lines:
                for market in (line.maker, line.hedge):
                    self.touching.setdefault(market.name, []).append(line)
            self._scan_all()
        lines = self._refresh(now, names) if names else ()
        todo, self.due = self.due, {}
        for line in lines:
            maker, hedge = line.maker.name, line.hedge.name
            hot = self.hot[maker] or self.hot[hedge]
            for scenario in SCENARIOS:
                quote, reason = self.screen(now, line, scenario)
                for policy in self.groups[line.route.direction, scenario]:
                    if (policy in todo or line.index in policy.resting
                            or hot and (policy in self.hot[maker] or policy in self.hot[hedge])):
                        todo.setdefault(policy, []).append(line)
                    elif policy.closed or maker in policy.paused:
                        continue
                    elif quote is None:
                        policy.risk.blocks[line.leg.family][reason] += 1
                    else:
                        todo[policy] = [line]
        for policy, changed in todo.items():
            policy.turn(now, changed)

    # -- public state ----------------------------------------------------------------
    def _refresh(self, now, names):
        """Bring debits and views up to date; return the current lines they touch, in order."""
        engine, touched = self.engine, set()
        for name in names:
            market = engine.markets[name]
            pair, usable = market.pair, market.usable
            if usable and market.since != self.bases[name]:
                self.bases[name] = market.since
                for policy in self.policies:
                    policy.reset(market)
            watch = self.watch[name]
            if watch:
                moved = {policy: None for level, (shown, policies) in watch.items()
                         if pair.depth(*level) != shown for policy in policies}
                for policy in moved:
                    policy.settle(market)
            fresh = view(pair) if usable else DEAD
            old = self.views[name]
            if fresh != old:
                self.views[name] = fresh
                touched.update(self.touching.get(name, ()))
                if (fresh is DEAD) != (old is DEAD):
                    self._health(name)
            for policy in self.hot[name]:
                own = policy.view(market)
                if own != policy.seen.get(name):
                    policy.seen[name] = own
                    if fresh == old:  # Only this path's effective depth moved.
                        lines = self.due.setdefault(policy, [])
                        lines += [x for x in self.touching.get(name, ())
                                  if x.route.direction == policy.direction and x not in lines]
        for venue in list(self.stale):
            if self.fresh(venue, now):
                del self.stale[venue]
                engine.timer(engine.updated[venue] + FRESH + 1, 0, self._expire, venue)
                self._scan_all()
        if len(touched) > 1:
            return sorted(touched, key=lambda x: x.index)
        return touched

    def _health(self, name):
        for policy in self.policies:
            if policy.exposures:
                self.due.setdefault(policy, [])
        if not self.eligible:
            self.eligible = any(self.views[x.maker.name] is not DEAD and self.views[x.hedge.name] is not DEAD
                                for x in self.touching.get(name, ()))

    def fresh(self, venue, now):
        """An accepted update on any market of the event there within five seconds."""
        last = self.engine.updated[venue]
        return last is not None and now - last <= FRESH

    def _expire(self, venue):
        now = self.engine.now
        if self.fresh(venue, now):
            self.engine.timer(self.engine.updated[venue] + FRESH + 1, 0, self._expire, venue)
            return
        self.stale[venue] = None
        for policy in self.policies:
            if policy.orders:
                self.due.setdefault(policy, [])
        self._wake()

    def screen(self, now, line, scenario, policy=None, terms=None):
        """(Quote or None, reason) for a new quote, or for the live one in ``terms``.

        A pure function of the two views, so equal books share one result across paths.
        """
        if self.stale:
            return None, "stale"
        maker, hedge = line.maker, line.hedge
        a, b = ((self.views[maker.name], self.views[hedge.name]) if policy is None
                else (policy.view(maker), policy.view(hedge)))
        if a is DEAD or b is DEAD:
            return None, "book"
        key = line.index, scenario, a[0], b[1][line.token], terms and terms[1:]
        found = self.memo.get(key)
        if found is None:
            fees, debits = self.inputs.fees[scenario], policy and policy.synced(maker, hedge)
            if terms is None:
                found = pricing.admit(line.route, ORDER_QTY, maker.pair, hedge.pair, debits, fees,
                                      line.rules, line.hedge_rules)
            else:
                quote, size, filled, paid = terms[0], *terms[3:]
                found = pricing.recheck(quote, size, maker.pair, hedge.pair, debits, fees, line.hedge_rules,
                                        filled=filled, paid=paid)
            if len(self.memo) >= MEMO:
                self.memo.clear()
            self.memo[key] = found
        return found

    def finish(self):
        for policy in self.policies:
            policy.finish(self.end)
        self.marks.finish()


# -- one path ------------------------------------------------------------------------

class Policy:
    def __init__(self, board, label, direction, scenario, cell, path):
        self.board, self.label, self.direction, self.scenario = board, label, direction, scenario
        self.cell, self.name = cell, path
        self.maker_venue, self.hedge_venue = DIRECTIONS[direction]
        self.lag, self.hedge_lag = cell
        lags = dict(place_ns=str(self.lag), cancel_ns=str(self.lag))
        self.path = board.engine.path(label, VARIANTS[path], dict.fromkeys(DIRECTIONS[direction], lags), self._listen)
        self.risk, self.ledger = Risk(board.inputs.outcomes), Ledger(board.inputs.outcomes)
        self.control = Ledger(board.inputs.outcomes) if cell == BASE else None
        self.quoting = Quoting()
        self.ledgers = (self.ledger, self.control) if self.control else (self.ledger,)
        self.debits, self.spent, self.levels = Debits(), {}, {}  # market -> levels ever, now debited
        self.seen = {}  # market -> own view when last compared
        self.fees, self.bound = board.inputs.fees[scenario], MAKER[self.maker_venue, scenario]
        self.orders, self.resting = {}, {}  # by order ID and by line
        self.exposures, self.flights = {}, {}
        self.paused = set()  # maker markets with a filled order or exposure outstanding
        self.inbox, self.visited = [], {}
        self.scan = self.closed = False
        self.lots = self.sent = 0
        self.output = board.output.attach(self)

    def _listen(self, event):
        self.inbox.append(event)
        self.board.wake(event.time, self)

    # -- own depth -------------------------------------------------------------------
    def synced(self, *markets):
        """Debits ready to read for these markets, or None when displayed depth is all ours."""
        used = [m for m in markets if m.name in self.spent]
        for market in used:
            self.debits.sync(market.pair)
        return self.debits if used else None

    def view(self, market):
        public = self.board.views[market.name]
        levels = self.levels.get(market.name)
        if not levels or public is DEAD:
            return public
        # A debited level past the last one the public walk needs cannot change the walk.
        for side, price in levels:
            walk = public[1][1 - side][0]
            last = walk[-1][0] if walk else 0
            if (price <= last) if side else (10**4 - price <= last):
                return view(market.pair, self.synced(market))
        return public

    def spend(self, market, book, side, taken):
        self.debits.spend(market.pair, book, side, taken)
        token = market.pair.keys.index(book)
        levels = {(int(side == "BUY") ^ token, 10**4 - price if token else price) for price, _ in taken}
        self.spent.setdefault(market.name, set()).update(levels)
        self._track(market, levels)

    def settle(self, market):
        """Displayed size moved at a level this path debited."""
        self.debits.sync(market.pair)
        self._track(market, self.levels.get(market.name, ()))

    def reset(self, market):
        """Re-anchored after a break: nothing we took is available until new size is added."""
        if market.name in self.spent:
            self.debits.reset(market.pair)
            self._track(market, self.spent[market.name])

    def _track(self, market, levels):
        """Watch exactly the levels whose available size differs from the displayed one."""
        name, factor = market.name, unit(market.venue)
        watch, mine = self.board.watch[name], self.levels.setdefault(name, set())
        for level in tuple(levels):
            shown = market.pair.depth(*level)
            row = watch.setdefault(level, [shown, {}])
            row[0] = shown
            if self.debits.available(market.pair, *level, shown * factor) != shown * factor:
                row[1][self] = None
                mine.add(level)
            else:
                row[1].pop(self, None)
                mine.discard(level)
                if not row[1]:
                    del watch[level]
        if mine:
            self.board.hot[name][self] = None
        else:
            self.board.hot[name].pop(self, None)
            self.seen.pop(name, None)

    # -- one timestamp ---------------------------------------------------------------
    def turn(self, now, changed):
        self.output.note(now, self.board.engine.scope)
        while self.inbox:
            self._hear(now, self.inbox.pop(0))
        if self.flights:
            for flight in [f for f in self.flights.values() if f.due <= now]:
                self._land(now, flight)
        self._deadlines(now)
        self._drain()
        self._cancels(now)
        for exposure in sorted(self.exposures.values(), key=self._oldest):
            self._hedge(now, exposure)
        if self.orders and self.exposures:
            self._cancels(now)  # A new reservation can itself reach a limit.
        self.closed = bool(self.risk.stopped) or now >= self.board.wind
        self.paused = {x.line.maker.name for x in self.exposures.values()}
        self.paused.update(r.line.maker.name for r in self.orders.values()
                           if r.left != ORDER_QTY or r.reason == "partial")
        if not self.closed:
            if self.scan:
                changed = [x for x in self.board.lines if x.route.direction == self.direction]
            elif len(changed) > 1:
                changed.sort(key=lambda x: x.index)
            for line in changed:
                self._visit(now, line)
        self.scan = False
        self._drain()

    def _drain(self):
        events = self.risk.events
        if events:
            for event in events:
                size = event["reason"] == "quantity"
                scale = 10**12 if size else 1
                market = event["market"] if size and event["limit"] == MARKET_QTY else None
                self.output.add(self, event["kind"], dict(
                    market=market, lot=event["lot"], reason=event["reason"],
                    observed=event["observed"] * scale, limit=event["limit"] * scale))
            events.clear()

    def _oldest(self, exposure):
        return self.ledger.fifo[exposure.line.leg][0].id

    def _open(self, exposure):
        return self.ledger.fifo.get(exposure.line.leg, ())

    # -- 1. what the passive engine reported -----------------------------------------
    def _hear(self, now, event):
        rest = self.orders[event.order.id]
        flagged = bool(STRESS.intersection(event.flags))
        if flagged:
            for ledger in self.ledgers:
                ledger.flag(rest.id)
        if event.kind == "rest":
            rest.since = now
            self.board.wake(now + REJOIN, self)
        elif event.kind == "fill":
            self._fill(now, rest, event)
        elif event.kind == "censor" and event.remaining:
            for ledger in self.ledgers:  # It may have filled: the reservation stays to the end.
                ledger.unknown(rest.line.leg.family)
            self._gone(now, rest, "censored", CENSORS.get(event.reason, "route"))
        elif event.kind == "reject":
            reason = REJECTS.get(event.reason, "book")
            self.risk.block(rest.line.leg.family, reason)
            self.risk.terminate(rest.id, now)
            self._gone(now, rest, "rejected", reason)
        else:
            self.risk.terminate(rest.id, now)
            self._gone(now, rest, "cancelled", event.reason or rest.reason)

    def _gone(self, now, rest, how, reason=None):
        self.quoting.end(rest.line.leg.family, how, reason, None if rest.since is None else now - rest.since)
        del self.orders[rest.id], self.resting[rest.line.index]
        self.scan = True

    def _fill(self, now, rest, event):
        line, qty = rest.line, event.qty * unit(self.maker_venue)
        fee, rest.fee = self.fees.charge(rest.fee, rest.quote.price, qty, now)
        self.lots += 1
        lot, imputed = self.lots, event.mode == "imputed"
        h0 = self._best(line.hedge, line.route.hedge_book, "BUY")
        bid0 = self._best(line.maker, line.route.book, "SELL")
        for ledger in self.ledgers:
            ledger.fill(lot, now, rest.id, line.leg, rest.quote.price, qty, fee, h0, bid0, imputed=imputed)
        self.risk.maker_fill(rest.id, now, lot, qty, fee)
        self.output.add(self, "fill", dict(
            id=rest.id, market=line.maker.name, book=line.route.book, claim=line.route.claim,
            price=rest.quote.price, qty=event.qty, mode=event.mode, trade=event.trade, drop=event.drop,
            fee=fee, flags=list(event.flags), rested_ns=None if rest.since is None else now - rest.since,
            hedge_best=rest.quote.hedge_best, hedge_last=rest.quote.last, h0=h0, bid0=bid0), lot)
        self.board.marks.watch(now, line, self, lot)
        rest.left -= qty
        exposure = self.exposures.setdefault(line.index, Exposure(line, rest.quote))
        exposure.fresh += qty
        exposure.paid += fee
        if exposure.flat:
            exposure.tick = exposure.tick or now
        elif exposure.down:
            self.risk.rearm(lot, None)
        else:
            self._suspend(now, exposure, line.hedge)
        self.board.wake(now + HEDGE_AGE, self)
        self.board.wake(now + HARD_AGE, self)
        if not rest.left:
            self._gone(now, rest, "filled")

    def _best(self, market, book, side):
        return pricing.best(market.pair, book, side, self.synced(market)) if market.usable else None

    # -- 2. IOC arrivals -------------------------------------------------------------
    def _land(self, now, flight):
        market, x = flight.market, flight.exposure
        line, sale = x.line, flight.side == "SELL"
        book = line.route.book if sale else line.route.hedge_book
        if market.legs and market.broken is not None and now - market.broken[0] <= RECOVERY:
            self._suspend(now, x, market)  # Deferred with its limit until the first valid anchor.
            if not flight.deferred:
                flight.deferred = True
                self.board.wake(market.broken[0] + RECOVERY + 1, self)
            return
        if not market.usable or market.legs[market.pair.keys.index(book)].claim != flight.leg.claim:
            self._unknown(now, flight, "unknown")
            return
        taken, h1, reason = [], self._best(market, book, flight.side), "miss"
        if not self.board.fresh(market.venue, now):
            reason = "stale"
        elif sale and line.index in self.resting:
            reason = "occupied"
        else:
            debits = self.synced(market)
            fill = pricing.execute(market.pair, book, flight.side, flight.qty, flight.limit, debits)
            order = FeeOrder(f"{self.label}:ioc:{flight.id}", book, flight.side, Role.TAKER)
            for price, qty in fill.taken:
                fee, order = self.fees.charge(order, price, qty, now)
                taken.append((price, qty, fee))
            if taken:
                self.spend(market, book, flight.side, fill.taken)
                reason = "ok" if fill.filled_atoms == flight.qty else "partial"
        marks = self._marks(flight)
        self.risk.result(flight.id, now, taken)
        self.ledger.result(flight.id, now, taken, h1)
        del self.flights[flight.id]
        left = flight.qty - sum(qty for _, qty, _ in taken)
        self._result(flight.id, market, flight.qty - left, left, marks, h1, taken, reason)
        if left:
            self._next(now, x, flight.stage, left)
        if not self._open(x):
            del self.exposures[line.index]
            self.scan = True
        elif x.flat and x.tick is None:
            x.tick = now

    def _marks(self, flight):
        name = "bid0" if flight.side == "SELL" else "h0"
        return [getattr(self.ledger.lots[lot], name) for lot, _ in flight.lots]

    def _unknown(self, now, flight, reason):
        """Never release what an unknown execution reserved."""
        self.ledger.unknown(flight.exposure.line.leg.family, flight.id)
        self.output.add(self, "result", dict(id=flight.id, filled=None, remaining=None, h0=self._marks(flight),
                                             h1=None, taken=[], reason=reason))
        del self.flights[flight.id]

    def _result(self, id, market, filled, left, marks, h1, taken, reason):
        native = unit(market.venue)
        self.output.add(self, "result", dict(
            id=id, filled=filled // native, remaining=left // native, h0=marks, h1=h1,
            taken=[[price, qty // native, fee] for price, qty, fee in taken], reason=reason))

    def _next(self, now, x, stage, qty):
        """Units a stage left behind."""
        if x.flat or stage in ("final", "flatten"):
            return
        if stage == "primary":
            x.again.append((now + RETRY, "retry", qty))
            self.board.wake(now + RETRY, self)
        else:
            x.again.append((now, "final", qty))

    # -- 3. ages and breaks ----------------------------------------------------------
    def _suspend(self, now, x, market):
        """A break stops the hard clock of open lots; timeliness keeps running."""
        if x.flat or x.down or market.broken is None or now - market.broken[0] > RECOVERY:
            return
        x.down, x.since = market, market.broken[0]
        for lot in self._open(x):
            self.risk.rearm(lot.id, None)
        self.board.wake(x.since + RECOVERY + 1, self)

    def _deadlines(self, now):
        for x in self.exposures.values():
            if x.down is None and not x.flat:
                self._suspend(now, x, x.line.hedge)
            if x.down and (x.down.usable or x.down.broken is None or now - x.since > RECOVERY):
                due = now
                if x.down.usable:
                    due += HARD_AGE
                    for lot in self._open(x):
                        self.ledger.restart([lot.id], max(x.since, lot.t), now)
                    self.board.wake(due, self)
                for lot in self._open(x):
                    self.risk.rearm(lot.id, due)
                x.down = None
        due = self.risk.next_ns()
        if due is not None and due <= now:
            self.risk.advance(now)
        for x in self.exposures.values():
            if x.flat:
                continue
            late = None if x.down else next(
                (lot for lot in self._open(x) if self.risk.lots[lot.id].due <= now), None)
            if late:
                x.flat, x.tick, x.fresh, x.again = True, now, 0, []
                self.risk.latch(now, "deadline", None, late.id, now - late.clock, HARD_AGE)
            elif x.fresh and now >= self._open(x)[0].t + HEDGE_AGE:
                x.again.append((now, "final", x.fresh))
                x.fresh = 0

    # -- 4. cancels ------------------------------------------------------------------
    def _cancels(self, now):
        if not self.orders:
            return
        halted = "end" if now >= self.board.wind else self.risk.halted()
        for rest in self.orders.values():
            if rest.cancel_due is not None:
                continue
            rest.reason = rest.reason or halted or self._why(now, rest)
            # A broken market has frozen the order; its recovery ends it.
            if rest.reason and rest.since is not None and rest.line.maker.usable:
                self.path.cancel(rest.id)
                self.risk.request_cancel(rest.id)
                rest.cancel_due = now + self.lag

    def _why(self, now, rest):
        line, filled, paid = rest.line, 0, 0
        if line not in self.board.current:
            return "route"
        for x in self.exposures.values():
            if x.line.maker is line.maker:
                if x.line is not line or not self._gathering(now, x):
                    return "partial"
                filled, paid = x.fresh, x.paid
        if not self._timely(line):
            return "delay"
        q = rest.quote
        quote, reason = self.board.screen(now, line, self.scenario, self,
                                          (q, q.price, q.cap, rest.left, filled, paid))
        if quote is None:
            return reason
        if rest.since is not None and now - rest.since >= REJOIN and not filled:
            best = line.maker.top(line.route.book)[0]
            if best is not None and best > q.price:
                return "ok"  # Outbid: leave to rejoin.
        return None

    def _gathering(self, now, x):
        """make_k only: partials of a resting order below the hedge minimum."""
        return (self.direction == "make_k" and not x.flat and not x.again
                and x.fresh == sum(lot.qty for lot in self._open(x)) and not x.line.hedge_rules.size(x.fresh))

    def _timely(self, line):
        """A known hold that lets a hedge arrive within two seconds."""
        delay = self.board.delay[line.hedge.name]
        return delay is not None and self.hedge_lag + delay <= HEDGE_AGE

    # -- 5. hedges -------------------------------------------------------------------
    def _hedge(self, now, x):
        if x.flat:
            if x.tick is not None and x.tick <= now:
                self._flatten(now, x)
            return
        clear = x.line.index not in self.resting
        for row in [row for row in x.again if (clear if row[0] is None else row[0] <= now)]:
            x.again.remove(row)
            self._stage(now, x, *row[1:])
        if x.line.hedge_rules.size(x.fresh):
            self._stage(now, x, "primary", 0)

    def _stage(self, now, x, stage, qty):
        """Send one stage for ``qty`` plus any smaller leftovers; failure moves on at once."""
        qty, x.fresh = qty + x.fresh, 0
        sale = None
        if stage == "final":
            sale = self._terms(now, x, "SELL", stage, qty)
            if sale[0] is None and self._send(now, x, stage, "SELL", *sale[1:]):
                x.fresh = qty - sale[1]
                return
        terms = self._terms(now, x, "BUY", stage, qty)
        reason, size = terms[:2]
        if reason is None:
            if self._send(now, x, stage, "BUY", *terms[1:]):
                x.fresh = qty - size
                return
            reason = "capital"
        elif sale and sale[0] == "occupied":
            x.again.append((None, "final", qty))  # Our own cancel is on its way.
            return
        else:
            self.risk.block(x.line.leg.family, reason, hedge=True)
        if size:
            self._blocked(now, x, stage, size, reason)
        self._next(now, x, stage, qty)
        if stage == "retry":
            x.again.pop()
            self._stage(now, x, "final", qty)

    def _terms(self, now, x, side, stage, qty):
        """(block reason or None, legal size, limit, due, delay)."""
        line, sale = x.line, side == "SELL"
        market, rules = (line.maker, line.rules) if sale else (line.hedge, line.hedge_rules)
        size, limit = rules.size(qty), stage_limit(x.quote, stage, side, rules)
        delay = self.board.delay[market.name]
        due = None if delay is None else now + self.hedge_lag + delay
        last = None
        if stage in ("primary", "retry"):
            last = self._open(x)[0].t + HEDGE_AGE
        elif stage == "final" and not x.down:
            last = min(self.risk.lots[lot.id].due for lot in self._open(x))
        own = self.resting.get(line.index) if sale else None
        reason = None
        if not market.usable:
            reason = "book" if market.legs else "route"
        elif not size:
            reason = "minimum"
        elif not self.board.fresh(market.venue, now):
            reason = "stale"
        elif due is None:
            reason = "delay"
        elif last is not None and due > last:
            reason = "deadline"
        elif limit is None:
            reason = "grid"
        elif own and (own.cancel_due is None or own.cancel_due > due):
            reason = "occupied"
        return reason, size, limit, due, delay

    def _send(self, now, x, stage, side, size, limit, due, delay):
        line = x.line
        market, leg = (line.maker, line.leg) if side == "SELL" else (line.hedge, line.hedge_leg)
        lots = self.ledger.allocate(line.leg, size)
        if self.risk.reduce(self.sent + 1, now, leg, limit, lots, TAKER[market.venue]):
            return False
        self.sent += 1
        self.ledger.attempt(self.sent, stage, leg, lots)
        self.flights[self.sent] = Flight(self.sent, x, stage, side, market, leg, size, limit, due, lots)
        self._attempt(x, stage, side, size, limit, due, delay, lots, "ok")
        self.board.wake(due, self)
        return True

    def _attempt(self, x, stage, side, size, limit, due, delay, lots, reason):
        line = x.line
        book, market = ((line.route.book, line.maker) if side == "SELL" else (line.route.hedge_book, line.hedge))
        self.output.add(self, "attempt", dict(
            id=self.sent, lots=[lot for lot, _ in lots], stage=stage, book=book, qty=size // unit(market.venue),
            limit=limit, delay_ns=delay, due_ns=due, reason=reason))

    def _blocked(self, now, x, stage, size, reason):
        """A refused stage is an attempt and its result, but moves nothing."""
        lots = self.ledger.allocate(x.line.leg, size)
        self.sent += 1
        self._attempt(x, stage, "BUY", size, None, None, None, lots, reason)
        self._result(self.sent, x.line.hedge, 0, size, [self.ledger.lots[lot].h0 for lot, _ in lots], None, [],
                     reason)

    def _flatten(self, now, x):
        line, x.tick = x.line, now + SECOND
        qty = self.ledger.available(line.leg)
        if qty:
            allowed = {side: self._terms(now, x, side, "flatten", qty) for side in ("SELL", "BUY")}
            local, remote = (allowed[side][0] is None for side in ("SELL", "BUY"))
            reason = allowed["BUY"][0] or allowed["SELL"][0] or "depth"
            while local or remote:
                debits = self.synced(line.maker, line.hedge)
                order = pricing.flatten(line.route, qty, line.maker.pair, line.hedge.pair, debits, self.fees,
                                        line.rules, line.hedge_rules, local=local, remote=remote)
                if order is None:
                    break
                if self._send(now, x, "flatten", order.side, order.size, order.limit, *allowed[order.side][3:]):
                    self.board.wake(x.tick, self)
                    return
                local, remote = local and order.kind != "local", remote and order.kind != "hedge"
                reason = None  # Already counted as capital.
            if reason:
                self.risk.block(line.leg.family, reason, hedge=True)
            if not line.rules.size(qty) and not line.hedge_rules.size(qty):
                x.tick = None  # Dust: nothing can trade until more units return.
                return
        self.board.wake(x.tick, self)

    # -- 6. placements ---------------------------------------------------------------
    def _visit(self, now, line):
        if (line.index in self.resting or line.maker.name in self.paused or self.visited.get(line.index) == now):
            return
        self.visited[line.index] = now
        quote, reason = self.board.screen(now, line, self.scenario, self)
        if quote is not None and not self._timely(line):
            quote, reason = None, "delay"
        if quote is None:
            self.risk.block(line.leg.family, reason)
            return
        id = self.path.last_id + 1
        cap = stage_limit(quote, "retry", "BUY", line.hedge_rules)
        if self.risk.entry(id, now, line.leg, quote.price, quote.size, self.bound, self.hedge_venue, cap,
                           TAKER[self.hedge_venue]):
            return
        sent = self.path.place(line.route.book, "BUY", quote.price, quote.size // unit(self.maker_venue))
        require(sent == id, "maker order identity")
        for ledger in self.ledgers:
            ledger.order(line.leg.family)
        self.orders[id] = self.resting[line.index] = Rest(
            id, line, quote, quote.size, FeeOrder(f"{self.label}:{id}", line.route.book, "BUY", Role.MAKER))

    # -- the exclusive end -----------------------------------------------------------
    def finish(self, now):
        self.output.note(now, self.board.engine.scope)
        while self.inbox:
            self._hear(now, self.inbox.pop(0))
        for flight in list(self.flights.values()):
            self._unknown(now, flight, "end")
        self._drain()
        for name, stats in self.path.coverage.items():
            missed = stats["missed"][0] * unit(self.maker_venue)
            for ledger in self.ledgers:
                ledger.missed(MARKET_TYPES[self.board.inputs.types[name]], missed)


# -- files ---------------------------------------------------------------------------

class Output:
    """The three paths of one direction, scenario and cell, one timestamp at a time.

    A fill's row number is its lot ID on the wire, so rows wait until the timestamp is
    complete and P, N and O can be written in order.
    """

    def __init__(self, writer):
        self.writer = writer
        self.paths, self.rows, self.numbers, self.seen, self.marks = {}, {}, {}, {}, {}
        self.time = self.scope = None

    def attach(self, policy):
        self.paths[policy.name] = policy
        self.rows[policy.name], self.numbers[policy.name], self.marks[policy.name] = [], {}, []
        self.seen[policy.name] = dict.fromkeys(policy.risk.capital, 0)
        return self

    def note(self, now, scope):
        if now != self.time:
            self.flush()
            self.time, self.scope = now, scope

    def add(self, policy, kind, body, lot=None):
        self.rows[policy.name].append((kind, body, lot))

    def mark(self, policy, now, scope, lot, horizon, prices):
        self.note(now, scope)
        self.marks[policy.name].append((self.numbers[policy.name][lot], horizon, prices))

    def flush(self):
        for name in self.paths:
            self._path(name)

    def _path(self, name):
        numbers, rows, seen = self.numbers[name], self.rows[name], self.seen[name]
        for kind, body, lot in rows:
            if kind == "attempt":
                body["lots"] = [numbers[x] for x in body["lots"]]
            elif kind in ("stop", "breach") and body["lot"] is not None:
                body["lot"] = numbers[body["lot"]]
            n = self.writer.row(self.time, self.scope, name, "policy", kind, body)
            if lot is not None:
                numbers[lot] = n
        rows.clear()
        for venue, log in self.paths[name].risk.capital.items():
            for now, high, end in log[seen[venue]:]:
                self.writer.row(now, self.scope, name, "policy", "capital", dict(venue=venue, high=high, end=end))
            seen[venue] = len(log)
        marks = self.marks[name]
        for n, horizon, prices in sorted(marks, key=lambda x: x[:2]):
            self.writer.row(self.time, self.scope, name, "policy", "mark", dict(fill=n, horizon_ns=horizon, **prices))
        marks.clear()

    def finish(self, now, scope, coverage, eligible, shape):
        self.note(now, scope)
        for name, policy in self.paths.items():
            self._path(name)
            for body in quoting_bodies(policy.quoting, policy.risk):
                self.writer.row(now, scope, name, "policy", "quoting", body)
            for mode, ledger, risk in (("policy", policy.ledger, policy.risk), ("unhedged", policy.control, None)):
                for row in ledger.close(risk)["summaries"] if ledger else ():
                    if row["family"] == "event":
                        if risk is None:
                            row.update(peak_loss=0, peak_stress=0, peak_capital=[0, 0])
                        if shape is None:
                            row["voids"] = [[*v[:4], None, v[5]] for v in row["voids"]]
                    self.writer.row(now, scope, name, mode, "summary", summary_body(row, eligible))
        for row in coverage:
            self.writer.row(now, scope, None, None, "coverage", row)
        return self.writer.finish()


class Outputs:
    """Routes each policy to the output of its run."""

    def __init__(self, make):
        self.make, self.files = make, {}

    def attach(self, policy):
        run = policy.direction, policy.scenario, policy.cell
        if run not in self.files:
            self.files[run] = Output(self.make(*run))
        return self.files[run].attach(policy)


class Idle:
    """A path of an event without one matched market."""

    def __init__(self, outcomes, direction, scenario, cell, path):
        self.direction, self.scenario, self.cell, self.name = direction, scenario, cell, path
        self.risk, self.ledger = Risk(outcomes), Ledger(outcomes)
        self.control = Ledger(outcomes) if cell == BASE else None
        self.quoting = Quoting()


class HedgedMaker:
    """Supervisor-facing callable: twenty §7 outputs, then one manifest and receipt."""

    def __init__(self, context):
        self.inputs = Inputs(context["config"])
        self.root = Path(context["output_directory"])
        require(self.root.is_dir() and not any(self.root.iterdir()), "output directory must be empty")
        self.binding = {k: context[k] for k in ("run_id", "attempt_id", "group", "identity")}
        self.outputs = Outputs(self._writer)
        self.board = Board(self.inputs, self.outputs) if self.inputs.markets else None
        if not self.board:  # Nothing to quote: the event still reports, as ineligible.
            for run in RUNS:
                for path in PATHS:
                    self.outputs.attach(Idle(self.inputs.outcomes, *run, path))
        self.clock, self.terminal = CutClock(self.inputs.snapshot), None
        self.poisoned = self.finished = False

    def _writer(self, direction, scenario, cell):
        path = self.root / run_name(direction, scenario, cell)
        path.mkdir(parents=True)
        return MakerWriter(path, protocol_sha256=self.inputs.config["protocol_sha256"], event_id=self.inputs.event,
                           shape_id=self.inputs.shape, direction=direction, scenario=scenario,
                           maker_ns=cell[0], hedge_ns=cell[1])

    def __call__(self, cut):
        require(not self.poisoned and self.terminal is None, "closed hedged maker")
        self.poisoned = True
        if self.board:
            self.board.engine(cut)
        elif cut.kind == "initial":
            self.inputs.prepared.bind(cut.body)
        elif cut.kind == "cut":
            self.clock.observe(cut)
        else:
            self.clock.terminal()
        if cut.kind == "terminal":
            self.terminal = cut.sequence + 1
        self.poisoned = False

    def finish(self):
        require(self.terminal is not None and not self.poisoned and not self.finished, "missing terminal")
        self.poisoned = True
        inputs, board = self.inputs, self.board
        if board:
            board.finish()
        now, scope = int(inputs.snapshot["config"]["end_ns"]), len(inputs.scopes) - 1
        coverage, eligible = inputs.coverage(board and board.engine), bool(board and board.eligible)
        results, check = {}, reconciler(inputs.snapshot)
        for run, output in self.outputs.files.items():
            output.finish(now, scope, coverage, eligible, inputs.shape)
            name = run_name(*run)
            results[name] = read_result(self.root / name, reconcile=check)
        summary = summary_of(results)
        manifest = manifest_of(inputs, results, summary)
        write_json_durable(self.root / "summary.json", summary)
        write_json_durable(self.root / "manifest.json", manifest)
        write_json_durable(self.root / "content_receipt.json", dict(
            version=1, semantic_sha256=digest(manifest), **self.binding, terminal=self.terminal))
        self.finished, self.poisoned = True, False


def build(context):
    return HedgedMaker(context)


build.sections = lambda config: PassiveEngine.sections
build.retention = lambda config, snapshot: required(snapshot)
