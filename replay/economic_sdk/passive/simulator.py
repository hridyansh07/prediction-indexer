"""Event-wide passive order clock. No quote generation or hedge feedback."""

from hashlib import sha256
from heapq import heappop, heappush

from analysis.claims import claim_id
from replay.economic_intervals import CutClock
from replay.economic_sdk import bounds, retention
from replay.economic_sdk.execution_terms import execution_delays
from replay.economic_sdk.outcomes import outcome_scope
from replay.preparation import encoded, sha
from replay.strategy_sdk import plain
from replay.streams.protocol import obj, require, uint

from .books import Pair, key
from .flow import UNIT
from .ledger import Ledger
from .market import Cancel, Market, Order, Place

# Due work before the first cut of a timestamp, then after its last cut.
SCOPE, RULE, EXPIRY, CANCEL, EVIDENCE, MARK, ARRIVE, DECIDE = range(8)
TIMER_COST = (512, 512, 512, 512, 3072, 2048, 512, 1024)


def _strings(value):
    if type(value) is int:
        return str(value)
    if isinstance(value, (list, tuple)):
        return [_strings(v) for v in value]
    if isinstance(value, dict):
        return {k: _strings(v) for k, v in value.items()}
    return value


def _hash(value):
    return sha256(encoded(value) + b"\n").hexdigest()


def _rules(policy):
    last = None
    for row in policy["rules"]:
        obj(row, "market from_ns bands step min_qty min_notional source")
        current = row["market"], uint(row["from_ns"])
        require(last is None or current > last, "passive rule order")
        last = current
        bands = []
        for band in row["bands"]:
            lo, hi, tick = map(uint, band)
            require(lo < hi <= UNIT + 1 and tick and (not bands or lo >= bands[-1][1]), "passive band")
            bands.append((lo, hi, tick))
        step = uint(row["step"])
        require(bands and step and row["source"] in ("assumed", "observed"), "passive rule")
        yield (*current, (bands, step, uint(row["min_qty"]), uint(row["min_notional"]),
                          row["source"] == "assumed"))


class PassiveSimulator:
    sections = frozenset(("record", "events"))

    def __init__(self, prepared, policy, commands, sink, *, source_sha256, engine=None,
                 economics=None, budget=None):
        self.prepared, self.snapshot = prepared, prepared.snapshot
        self.clock = CutClock(self.snapshot)
        self.now, self.scope = self.clock.start, 0
        self.sequence = -1
        self.terminal = self.poisoned = False
        self.sink, self.rows, self.bytes = sink, 0, 0
        self.commands = iter(commands)
        self.command_hash = sha256()
        self.last_id = self.command_count = 0
        self.active, self.cancelable = {}, {}
        self.heap, self.serial, self.counts = [], 0, [0] * 8
        self.budget = budget or bounds.StateBudget()
        policy = obj(plain(policy), "version markets latency rules")
        require(type(policy["version"]) is int and policy["version"] == 1, "passive version")
        names = policy["markets"]
        require(0 < len(names) <= 256 and names == sorted(set(names)), "passive markets")
        self.budget.charge(bounds.json_cost(policy) * 2 + 65536 * len(names))
        self.latency = {}
        for venue, lag in obj(policy["latency"], "kalshi polymarket").items():
            obj(lag, "place_ns cancel_ns")
            self.latency[venue] = uint(lag["place_ns"]), uint(lag["cancel_ns"])

        economics = dict(economics or {})
        if engine is not None:
            require(engine.resolver is not None and not engine.policy.include_rounding_refunds
                    and not engine.policy.include_account_rebates, "passive fee policy")
        fees = [engine.identity if engine else None,
                [[k, v.identity] for k, v in sorted(economics.items())]]
        outcomes = self.snapshot.get("outcomes") or {}
        doc = outcomes.get("document") or {}
        spaces = [s for s in doc.get("spaces", ()) if s["scope"] == "full_game"
                  and s["coverage"] == "EXHAUSTIVE"]
        space = spaces[0] if len(spaces) == 1 else {}
        keys = tuple(space.get("outcome_keys", ()))
        require(len(keys) <= 4096, "passive outcome limit")
        self.shape = space.get("space_shape_id")
        self.manifest = dict(version=1, snapshot_sha256=prepared.sha256, event_id=doc.get("event_id"),
                             shape_id=self.shape, outcomes_provider=outcomes.get("provider"),
                             settlement_model="normal_resolution_only", policy=policy,
                             source_sha256=sha(source_sha256), fees_sha256=_hash(fees))
        require(len(encoded(self.manifest)) + 1024 <= bounds.MAX_METADATA, "passive manifest")
        experiment = self.manifest["experiment_sha256"] = _hash(self.manifest)
        self.ledger = Ledger(keys, self.budget, economics, engine, experiment)
        self.markets, self.lookup = {}, {}
        self._pairs(names)
        for i, scope in enumerate(self.snapshot["scopes"]):
            self._timer(int(scope["start_ns"]), SCOPE, self._scope, i)
        for name, time, rule in _rules(policy):
            require(name in self.markets, "unselected passive rule")
            self._timer(max(self.now, time), RULE, self._rule, self.markets[name], rule)
        self._next()

    def _pairs(self, names):
        plans = {key(p): p for p in self.snapshot["plans"]}
        pairs = {}
        for scope in self.snapshot["scopes"]:
            for member in scope["members"]:
                name = member["market_id"]
                if name in names:
                    books = tuple(sorted(map(key, member["books"])))
                    if len(books) == 2 and all(k in plans for k in books):
                        pairs.setdefault(name, books)
        for name in names:
            books = pairs.get(name)
            require(books is not None and books[0] != books[1], "passive planned pair")
            venue = plans[books[0]]["venue"]
            require(venue in self.latency, "passive venue")
            if venue == "kalshi":
                books = books[::-1]  # outcome before complement
                require(books[0][0] == books[1][0] and books[0][1] == "outcome"
                        and books[1][1] == "complement", "passive Kalshi pair")
            else:
                require(books[0][0] != books[1][0], "passive PM pair")
            market = self.markets[name] = Market(self, name, Pair(books, plans, self.budget))
            for token, book in enumerate(books):
                plan = plans[book]
                require(book not in self.lookup and plan["venue"] == venue and plan["price_scale"] == "4"
                        and plan["quantity_scale"] == ("2" if venue == "kalshi" else "6"),
                        "passive plan conflict")
                self.lookup[book] = market, token

    def _scope(self, index):
        self.scope = index
        view = outcome_scope(self.snapshot, index)
        members = {m["market_id"]: m for m in self.snapshot["scopes"][index]["members"]}
        for name, market in self.markets.items():
            if name not in members:
                market.bind(None, "departure")
                continue
            books = market.pair.keys
            reason = None
            if sorted(map(key, members[name]["books"])) != sorted(books):
                reason = "identity_change"
            elif not self.shape:
                reason = "incompatible_space"
            elif not view.is_partition(books):
                reason = next((view.status(k)[0] for k in books if not view.leg(k)), "incompatible_space")
            elif any(view.leg(k).shape_id != self.shape or view.leg(k).market_id != name for k in books):
                reason = "incompatible_space"
            if reason:
                market.bind(None, reason)
                market.incident(reason)
                continue
            unit = 10**6 if market.pair.pm else 100
            market.bind(tuple(self.ledger.bind(name, k, claim_id(view.leg(k).keys, self.shape),
                                               view.leg(k).keys, unit) for k in books))

    @staticmethod
    def _rule(market, rule):
        market.rule = rule
        for order in list(market.slots.values()):
            if order.live and market.broken is None and market.validate(order) == "off_grid":
                market.end(order, "censor", "off_grid")

    def emit(self, kind, **body):
        row = _strings(dict(n=self.rows, t_ns=self.now, scope=self.scope, kind=kind, body=body))
        size = len(encoded(row)) + 1
        require(size <= bounds.MAX_LINE and self.rows < bounds.MAX_ROWS
                and self.bytes + size <= bounds.MAX_BYTES, "passive output limit")
        self.bytes += size
        self.rows += 1
        self.sink(row)
        return self.rows - 1

    def _timer(self, at, phase, callback, *args, priority=0):
        self.budget.charge(TIMER_COST[phase])
        self.serial += 1
        self.counts[phase] += 1
        heappush(self.heap, (at, phase, priority, self.serial, callback, args))

    def evidence_timer(self, at, callback, *args):
        require(self.counts[EVIDENCE] < 250_000, "passive evidence limit")
        self._timer(at, EVIDENCE, callback, *args)

    def mark_timer(self, at, market, row, horizon):
        require(self.counts[MARK] < 100_000, "passive mark limit")
        self._timer(at, MARK, market.sample, row, horizon, priority=row)

    def _advance(self, time, phase):
        while self.heap and self.heap[0][:2] < (time, phase):
            self.now, kind, _, _, callback, args = heappop(self.heap)
            self.counts[kind] -= 1
            self.budget.release(TIMER_COST[kind])
            callback(*args)
        self.now = time

    def _next(self):
        try:
            command = next(self.commands)
        except StopIteration:
            return
        self.command_count += 1
        require(self.command_count <= 100_000 and type(command) in (Place, Cancel)
                and type(command.time) is int and self.now <= command.time < self.clock.end
                and type(command.id) is int and self.last_id < command.id < 2**64, "passive tape")
        self.last_id = command.id
        self._timer(command.time, DECIDE, self._decide, command)

    def _decide(self, cmd):
        place = isinstance(cmd, Place)
        if place:
            require(cmd.book in self.lookup and cmd.side in ("BUY", "SELL")
                    and type(cmd.price) is int and 0 < cmd.price < UNIT
                    and type(cmd.qty) is int and 0 < cmd.qty < 2**64
                    and (cmd.expiry_ns is None or type(cmd.expiry_ns) is int
                         and self.now < cmd.expiry_ns < 2**64), "passive placement")
            book = cmd.book
        else:
            require(type(cmd.target) is int and cmd.target in self.cancelable, "passive cancel target")
            book, arrival, expiry = self.cancelable.pop(cmd.target)
            require(arrival <= self.now and (expiry is None or self.now < expiry), "passive cancel time")
        delay, = execution_delays(self.snapshot, [book], self.now)
        body = dict(id=cmd.id, action="place" if place else "cancel", target=None if place else cmd.target,
                    book=book if place else None, side=cmd.side if place else None,
                    price=cmd.price if place else None, qty=cmd.qty if place else None,
                    expiry_ns=cmd.expiry_ns if place else None, delay_ns=delay)
        self.command_hash.update(encoded(_strings([self.now, body])) + b"\n")
        self.emit("command", **body)
        market, token = self.lookup[book]
        place_lag, cancel_lag = self.latency[market.pair.plans[book]["venue"]]
        if place:
            self.budget.charge(512)
            arrival = self.now + place_lag
            self.cancelable[cmd.id] = book, arrival, cmd.expiry_ns
            order = Order(cmd, token, market.legs[token] if market.legs else None)
            reason = "occupied" if order.side in market.slots else market.validate(order)
            if reason:
                order.flags.add(reason)
                market.status(order, "reject")
            else:
                self.active[cmd.id] = order
                market.slots[order.side] = order
                for path in order.leg.portfolios:
                    path.reserve(order, cmd.qty)
                if cmd.expiry_ns is not None:
                    self._timer(cmd.expiry_ns, EXPIRY, self._due, cmd.id, "expire", priority=cmd.id)
                self._timer(arrival, ARRIVE, self._due, cmd.id, "rest", priority=cmd.id)
        elif cmd.target in self.active:
            market.status(self.active[cmd.target], "cancel_pending")
            self._timer(self.now + cancel_lag, CANCEL, self._due, cmd.target, "cancel", priority=cmd.id)
        self._next()

    def _due(self, identifier, action):
        order = self.active.get(identifier)
        if order is None:
            return
        market = self.markets[order.leg.market]
        if market.broken is not None:
            return  # Recovery owns even a placement, cancel or expiry in flight.
        if action == "rest":
            market.arrive(order)
        else:
            market.end(order, action)

    def _cut(self, cut):
        raw, time = self.clock.observe(cut)
        self._advance(time, EVIDENCE)
        touched = {}
        for transition in cut.body["book_transitions"]:
            target = self.lookup.get(key(transition["key"]))
            if target:
                market, token = target
                decisions, _ = touched.setdefault(market, ({}, []))
                require(token not in decisions, "duplicate passive transition")
                decisions[token] = transition["decision"]
        for i, obs in enumerate(cut.body.get("market_events", ())):
            event = obs["event"]
            trade = event["kind"] == "trade"
            if not trade and (event["kind"] != "book" or event["value"]["kind"] != "delta"):
                continue
            value = event["value"] if trade else event["value"]["value"]
            target = self.lookup.get(key(value))
            if target:
                market, token = target
                touched.setdefault(market, ({}, []))[1].append((i, token, obs, value, trade))
        staged = []
        for market in sorted(touched, key=lambda m: m.name):
            staged.extend(market.stage(cut, *touched[market], raw >= self.clock.start))
        for i, market, mid, side, price, ns, token, qty, depth in sorted(staged):
            market.observe((cut.risk_sequence, i, time), mid, side, price, ns, token, qty, depth)

    def __call__(self, cut):
        require(not self.terminal and not self.poisoned, "closed passive simulator")
        self.poisoned = True
        require(cut.sequence == self.sequence + 1, "passive sequence")
        self.sequence = cut.sequence
        if cut.kind == "initial":
            require(self.sequence == 0)
            retention.check(cut.body, retention.required(self.snapshot))
            self.prepared.bind(plain(cut.body))
        elif cut.kind == "cut":
            require(self.prepared.bound)
            self._cut(cut)
        else:
            require(self.prepared.bound and cut.kind == "terminal")
            self._advance(self.clock.terminal(), SCOPE)
            for market in self.markets.values():
                market.bind(None, "event_end")
                market.linker.reconcile()
            self.ledger.finish(self.now, self.emit)
            for market in self.markets.values():
                self.emit("coverage", market=market.name, **market.stats, marks=list(market.totals.values()))
            self.manifest["commands_sha256"] = self.command_hash.hexdigest()
            self.terminal = True
        self.poisoned = False
