"""One event's public clock, books and linkers, shared by any number of order paths."""

from heapq import heappop, heappush

from analysis.claims import claim_id
from replay.economic_intervals import CutClock
from replay.economic_sdk import bounds, retention
from replay.economic_sdk.outcomes import outcome_scope
from replay.strategy_sdk import plain
from replay.streams.protocol import obj, require, uint

from .books import Pair, key
from .flow import PATHS, UNIT
from .market import Leg, Market
from .path import Path

VENUES = ("kalshi", "polymarket")
# Due work before the first cut of a timestamp, then after its last cut. A callback
# may queue an earlier phase at the same time; it runs before the next callback.
SCOPE, RULE, EXPIRY, CANCEL, EVIDENCE, MARK, ARRIVE, DECIDE, TIMER, COMMIT = range(10)
TIMER_COST = (512, 512, 512, 512, 3072, 2048, 512, 1024, 1024, 512)
ORDER_PHASE = {"expire": EXPIRY, "cancel": CANCEL, "rest": ARRIVE}


def _rules(rows):
    last = None
    for row in rows:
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


def latencies(value):
    """{venue: {place_ns, cancel_ns}} as native (place, cancel) integer pairs."""
    result = {}
    for venue, lag in obj(value, " ".join(VENUES)).items():
        obj(lag, "place_ns cancel_ns")
        result[venue] = uint(lag["place_ns"]), uint(lag["cancel_ns"])
    return result


class PassiveEngine:
    """Feed every validated cut from initial to terminal. ``commit(now, names)`` runs once
    after all work at a timestamp that changed a ladder, health, binding or grid."""

    sections = frozenset(("record", "events"))

    def __init__(self, prepared, markets, rules, *, commit=None, budget=None):
        self.prepared, self.snapshot = prepared, prepared.snapshot
        self.clock = CutClock(self.snapshot)
        self.now, self.scope = self.clock.start, 0
        self.sequence = -1
        self.terminal = self.poisoned = False
        self.commit, self.changed = commit, set()
        self.paths = {}
        self.heap, self.serial, self.counts = [], 0, [0] * len(TIMER_COST)
        self.budget = budget or bounds.StateBudget()
        require(0 < len(markets) <= 256 and markets == sorted(set(markets)), "passive markets")
        self.budget.charge(bounds.json_cost(rules) * 2 + 65536 * len(markets))
        doc = (self.snapshot.get("outcomes") or {}).get("document") or {}
        spaces = [s for s in doc.get("spaces", ()) if s["scope"] == "full_game"
                  and s["coverage"] == "EXHAUSTIVE"]
        space = spaces[0] if len(spaces) == 1 else {}
        self.keys = tuple(space.get("outcome_keys", ()))
        require(len(self.keys) <= 4096, "passive outcome limit")
        self.shape = space.get("space_shape_id")
        self.legs = {}
        self.updated = dict.fromkeys(VENUES)  # Visible time of the last accepted book update.
        self.markets, self.lookup = {}, {}
        self._pairs(markets)
        for i, scope in enumerate(self.snapshot["scopes"]):
            self._timer(int(scope["start_ns"]), SCOPE, self._scope, i)
        for name, time, rule in _rules(rules):
            require(name in self.markets, "unselected passive rule")
            self._timer(max(self.now, time), RULE, self.markets[name].set_rule, rule)

    # -- strategy side ---------------------------------------------------------------
    def path(self, label, variant, latency, listen):
        """Register an independent path before the first cut. ``listen(event)`` is synchronous."""
        require(self.sequence < 0 and type(label) is str and label not in self.paths
                and variant in PATHS, "passive path")
        self.budget.charge(4096 + 1024 * len(self.markets))
        path = self.paths[label] = Path(self, label, (PATHS.index(variant),), latencies(latency), listen)
        return path

    def timer(self, at, rank, callback, *args):
        """Run after public work, arrivals and earlier decisions at ``at``, by rank then
        registration. Timers due at or after the exclusive end never run."""
        require(type(at) is int and at >= self.now, "passive timer")
        self._timer(at, TIMER, callback, *args, priority=rank)

    # -- scheduling ------------------------------------------------------------------
    def _timer(self, at, phase, callback, *args, priority=0):
        self.budget.charge(TIMER_COST[phase])
        self.serial += 1
        self.counts[phase] += 1
        heappush(self.heap, (at, phase, priority, self.serial, callback, args))

    def evidence_timer(self, at, callback, *args):
        require(self.counts[EVIDENCE] < 250_000, "passive evidence limit")
        self._timer(at, EVIDENCE, callback, *args)

    def order_timer(self, at, action, order, priority):
        self._timer(at, ORDER_PHASE[action], order.path.due, order, action, priority=priority)

    def decide(self, callback, command):
        require(self.now < self.clock.end, "passive command after end")
        self._timer(self.now, DECIDE, callback, command)

    def touch(self, market):
        if self.commit is not None:
            if not self.changed:
                self._timer(self.now, COMMIT, self._commit)
            self.changed.add(market.name)

    def _commit(self):
        names, self.changed = sorted(self.changed), set()
        self.commit(self.now, names)

    def _advance(self, time, phase):
        while self.heap and self.heap[0][:2] < (time, phase):
            self.now, kind, _, _, callback, args = heappop(self.heap)
            self.counts[kind] -= 1
            self.budget.release(TIMER_COST[kind])
            callback(*args)
        self.now = time

    # -- outlets, replaced by the frozen-tape recorder -------------------------------
    def admitted(self, leg):
        pass

    def interrupted(self, market, reason):
        pass

    def incident(self, market, reason, start=None):
        pass

    def finish(self):
        pass

    # -- public state ----------------------------------------------------------------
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
            require(venue in VENUES, "passive venue")
            if venue == "kalshi":
                books = books[::-1]  # outcome before complement
                require(books[0][0] == books[1][0] and books[0][1] == "outcome"
                        and books[1][1] == "complement", "passive Kalshi pair")
            else:
                require(books[0][0] != books[1][0], "passive PM pair")
            market = self.markets[name] = Market(self, name, venue, Pair(books, plans, self.budget))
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
                self.incident(market, reason)
                continue
            market.bind(tuple(self._leg(name, k, view.leg(k).keys, market.pair.pm) for k in books))

    def _leg(self, market, book, mask, pm):
        identity = market, book, claim_id(mask, self.shape)
        leg = self.legs.get(identity)
        if leg is None:
            self.budget.charge(4096 + 16 * len(self.keys))
            leg = self.legs[identity] = Leg(*identity, tuple(k in mask for k in self.keys),
                                            10**6 if pm else 100)
            self.admitted(leg)
        return leg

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
            decisions, events = touched[market]
            staged.extend(market.stage(cut, decisions, events, raw >= self.clock.start))
            if decisions:
                self.touch(market)
                if market.usable:
                    self.updated[market.venue] = raw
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
            self.finish()
            self.terminal = True
        self.poisoned = False
