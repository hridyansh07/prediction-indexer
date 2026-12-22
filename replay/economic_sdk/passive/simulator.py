"""Frozen command tape on one shared-admission P/N/O path, with its ledger and rows."""

from hashlib import sha256

from replay.economic_sdk import bounds
from replay.economic_sdk.execution_terms import execution_delays
from replay.preparation import encoded, sha
from replay.strategy_sdk import plain
from replay.streams.protocol import obj, require

from .engine import DECIDE, MARK, PassiveEngine, latencies
from .flow import PATHS
from .ledger import HORIZONS, Ledger, Mark, mark_totals
from .path import Cancel, Path, Place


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


class TapePath(Path):
    """All three variants under one command tape. Writes rows instead of calling back."""

    def __init__(self, run, latency):
        super().__init__(run, "tape", tuple(range(len(PATHS))), latency)

    def tell(self, order, event, reason=None):
        left = order.queue.remaining()
        self.run.emit("order", id=order.command.id, event=[event if q else "noop" for q in left],
                      remaining=left, ahead=[a if order.live and q else None
                                             for a, q in zip(order.queue.ahead, left)],
                      flags=sorted(order.flags))

    def filled(self, order, increments, mode, mid, before, trade, drop, qty):
        run = self.run
        fees = run.ledger.fill(order, increments, run.now, mode == "imputed")
        row = run.emit("fill", id=order.command.id, mode=mode, qty=increments,
                       trade=trade.ref if trade else None, drop=drop.ref if drop else None,
                       print_qty=trade.qty if trade else None, drop_qty=drop.qty if drop else None,
                       slice_qty=qty, before=before, cumulative=order.queue.filled,
                       fee=fees, flags=sorted(order.flags))
        deltas = tuple((fee["quote_delta"], fee["position_delta"]) if fee else None for fee in fees)
        run.mark(order.market, row, Mark(row, order.token, order.sign, order.command.price,
                                         increments, deltas, mid))

    def _portfolios(self, order):
        return self.run.ledger.accounts[order.leg].portfolios

    def unknown(self, order, reason, possible):
        for portfolio, qty in zip(self._portfolios(order), possible):
            portfolio.incomplete |= bool(qty)
        self.incident(order, reason, possible)

    def incident(self, order, reason, possible=None):
        self.run.incident(order.market, reason, order.command.id, possible)

    def reserve(self, order, quantities):
        for portfolio, qty in zip(self._portfolios(order), quantities):
            portfolio.reserve(order, qty)


class PassiveSimulator(PassiveEngine):
    def __init__(self, prepared, policy, commands, sink, *, source_sha256, engine=None,
                 economics=None, budget=None):
        policy = obj(plain(policy), "version markets latency rules")
        require(type(policy["version"]) is int and policy["version"] == 1, "passive version")
        self.sink, self.rows, self.bytes = sink, 0, 0
        self.commands = iter(commands)
        self.command_hash = sha256()
        self.command_count = 0
        self.cancelable = {}
        super().__init__(prepared, policy["markets"], policy["rules"], budget=budget)
        self.tape = self.paths["tape"] = TapePath(self, latencies(policy["latency"]))
        self.active = self.tape.orders
        self.marks = {name: {} for name in self.markets}
        self.totals = {name: mark_totals() for name in self.markets}

        economics = dict(economics or {})
        if engine is not None:
            require(engine.resolver is not None and not engine.policy.include_rounding_refunds
                    and not engine.policy.include_account_rebates, "passive fee policy")
        fees = [engine.identity if engine else None,
                [[k, v.identity] for k, v in sorted(economics.items())]]
        outcomes = self.snapshot.get("outcomes") or {}
        doc = outcomes.get("document") or {}
        self.manifest = dict(version=1, snapshot_sha256=prepared.sha256, event_id=doc.get("event_id"),
                             shape_id=self.shape, outcomes_provider=outcomes.get("provider"),
                             settlement_model="normal_resolution_only", policy=policy,
                             source_sha256=sha(source_sha256), fees_sha256=_hash(fees))
        require(len(encoded(self.manifest)) + 1024 <= bounds.MAX_METADATA, "passive manifest")
        experiment = self.manifest["experiment_sha256"] = _hash(self.manifest)
        self.ledger = Ledger(self.keys, self.budget, economics, engine, experiment)
        self._next()

    def emit(self, kind, **body):
        row = _strings(dict(n=self.rows, t_ns=self.now, scope=self.scope, kind=kind, body=body))
        size = len(encoded(row)) + 1
        require(size <= bounds.MAX_LINE and self.rows < bounds.MAX_ROWS
                and self.bytes + size <= bounds.MAX_BYTES, "passive output limit")
        self.bytes += size
        self.rows += 1
        self.sink(row)
        return self.rows - 1

    def incident(self, market, reason, identifier=None, possible=None, start=None):
        self.emit("incident", market=market.name, id=identifier, reason=reason,
                  from_ns=self.now if start is None else start, until_ns=self.now, possible=possible)

    def admitted(self, leg):
        self.ledger.open(leg)

    def mark(self, market, row, mark):
        for horizon in HORIZONS:
            require(self.counts[MARK] < 100_000, "passive mark limit")
            self._timer(self.now + horizon, MARK, self._sample, market, row, horizon, priority=row)
            self.marks[market.name][row, horizon] = mark

    def _sample(self, market, row, horizon, reason=None):
        mark = self.marks[market.name].pop((row, horizon), None)
        if mark:
            mark.sample(horizon, None if reason else market.pair.mid(), reason,
                        self.totals[market.name][horizon], self.emit)

    def interrupted(self, market, reason):
        for row, horizon in list(self.marks[market.name]):
            self._sample(market, row, horizon, "end" if reason == "event_end" else "break")

    def _next(self):
        try:
            command = next(self.commands)
        except StopIteration:
            return
        self.command_count += 1
        require(self.command_count <= 100_000 and type(command) in (Place, Cancel)
                and type(command.time) is int and self.now <= command.time < self.clock.end
                and type(command.id) is int and self.tape.last_id < command.id < 2**64, "passive tape")
        self.tape.last_id = command.id
        self._timer(command.time, DECIDE, self._decide, command)

    def _decide(self, cmd):
        place = isinstance(cmd, Place)
        if place:
            self.tape.check(cmd)
            book = cmd.book
            self.budget.charge(512)
            lag = self.tape.latency[self.lookup[book][0].venue][0]
            self.cancelable[cmd.id] = book, self.now + lag, cmd.expiry_ns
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
        (self.tape._place if place else self.tape._cancel)(cmd)
        self._next()

    def finish(self):
        self.ledger.finish(self.now, self.emit)
        for name, market in self.markets.items():
            self.emit("coverage", market=name, **market.stats, **self.tape.coverage[name],
                      marks=list(self.totals[name].values()))
        self.manifest["commands_sha256"] = self.command_hash.hexdigest()
