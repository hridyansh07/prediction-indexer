"""Incremental event settlement vectors, native maker fees and as-of marks."""

from dataclasses import dataclass, field

from replay.fees.domain import (Context, HypotheticalFill, Notional, Probability, Product,
                                Quantity, QuotePrice, Role, Side, Venue, fixed)
from replay.streams.protocol import require

from .flow import MS, PATHS, UNIT, zeros

HORIZONS = (100 * MS, 1000 * MS, 5000 * MS, 30000 * MS)
SCALE = 10**18


def asset_id(asset):
    return None if asset is None else (asset.kind.value, asset.chain, asset.token)


def assess(engine, experiment, order, path, qty, time):
    econ = order.leg.economics
    fee = dict(assessment=None, evidence="unknown", assumptions=[], charges=[],
               quote_delta=None, position_delta=None, reason="binding")
    if econ is None or engine is None:
        return fee
    instrument, orientation = order.leg.book
    venue, _, native = instrument.partition(":")
    context = Context(Venue(venue), Product.CLOB, order.leg.market.removeprefix(venue + ":"),
                      None, None, None, native, orientation, "passive_v1", "hypothetical")
    price = QuotePrice(order.command.price, econ.price_scale)
    quantity = Quantity(qty, econ.quantity_scale)
    try:
        amount = fixed(price.value * quantity.value, econ.quote_scale)
    except ValueError:
        fee["reason"] = "precision"
        return fee
    identity = f"{experiment}:{order.command.id}:{PATHS[path]}"
    index = order.indices[path]
    fill = HypotheticalFill(f"{identity}:{index}", context, econ, Side[order.command.side],
                            price, Probability(price.atoms, price.scale), quantity,
                            Notional(econ.quote, amount), time, Role.MAKER, identity, index,
                            index == 0, counterfactual_revision=identity)
    result, order.states[path] = engine.assess(fill, order_state=order.states[path])
    fee.update(assessment=result.identity, evidence=result.evidence.value,
               assumptions=sorted(result.assumptions), charges=sorted(
                   (c.component.value, asset_id(c.amount.asset),
                    c.amount.amount.atoms * 10**(18 - c.amount.amount.scale)) for c in result.charges))
    if result.net_deltas is None:
        fee["reason"] = "unknown"
    else:
        amounts = {d.asset: d.atoms * 10**(18 - d.scale) for d in result.net_deltas}
        if set(amounts) != {econ.quote, econ.outcome}:
            fee["reason"] = "asset"
        else:
            fee.update(quote_delta=amounts[econ.quote], position_delta=amounts[econ.outcome], reason=None)
    return fee


@dataclass(slots=True)
class Leg:
    market: str
    book: tuple
    claim: str
    wins: tuple[bool, ...]
    economics: object
    unit: int
    portfolios: tuple
    close: list = field(default_factory=zeros)
    peak_abs: list = field(default_factory=zeros)
    integral: list = field(default_factory=zeros)
    net_close: list = field(default_factory=zeros)
    last: list = field(default_factory=zeros)

    def advance(self, i, now):
        self.integral[i] += (now - self.last[i]) * self.close[i]
        self.last[i] = now

    def fill(self, i, now, pos, cash, fee, imputed):
        self.advance(i, now)
        self.close[i] += pos
        self.peak_abs[i] = max(self.peak_abs[i], abs(self.close[i]))
        net = fee["position_delta"]
        if net is None or self.net_close[i] is None:
            self.net_close[i] = None
        else:
            self.net_close[i] += net
        self.portfolios[i].fill(self.wins, cash, pos, fee["quote_delta"], net, imputed)


class Portfolio:
    """One quote asset and path. Values include cash; open stress is negative-only."""

    def __init__(self, keys):
        self.keys = keys
        self.cash = self.net_cash = 0
        self.values = [0] * len(keys)
        self.net = self.values.copy()
        self.excluded = self.values.copy()
        self.net_excluded = self.values.copy()
        self.open = self.values.copy()
        self.max_loss = self.net_max_loss = self.max_stress = 0
        self.incomplete = False

    def reserve(self, order, delta):
        pos = order.sign * delta * (SCALE // order.leg.unit)
        cash = -pos * order.command.price // UNIT
        for k, wins in enumerate(order.leg.wins):
            if wins == (order.sign < 0):
                self.open[k] += cash + (pos if wins else 0)
        if delta > 0:
            self.stress()

    def stress(self):
        self.max_stress = max(self.max_stress, -min(v + d for v, d in zip(self.values, self.open)))

    def fill(self, wins, cash, pos, net_cash, net_pos, imputed):
        self.cash += cash
        if net_cash is None:
            self.net = self.net_cash = self.net_max_loss = None
            if not imputed:
                self.net_excluded = None
        if self.net is not None:
            self.net_cash += net_cash
        for k, pays in enumerate(wins):
            gross = cash + (pos if pays else 0)
            self.values[k] += gross
            if not imputed:
                self.excluded[k] += gross
            if net_cash is not None:
                net = net_cash + (net_pos if pays else 0)
                if self.net is not None:
                    self.net[k] += net
                if not imputed and self.net_excluded is not None:
                    self.net_excluded[k] += net
        self.max_loss = max(self.max_loss, -min(self.values))
        if self.net is not None:
            self.net_max_loss = max(self.net_max_loss, -min(self.net))
        self.stress()

    def summary(self):
        worst = min(self.values)
        return dict(cash=self.cash, net_cash=self.net_cash, worst=worst,
                    key=self.keys[self.values.index(worst)], net_worst=min(self.net) if self.net else None,
                    without_imputed=min(self.excluded),
                    net_without_imputed=min(self.net_excluded) if self.net_excluded else None,
                    max_loss=self.max_loss, net_max_loss=self.net_max_loss,
                    max_stress=self.max_stress, incomplete=self.incomplete)


class Ledger:
    def __init__(self, keys, budget, economics, engine, experiment):
        self.keys, self.budget = keys, budget
        self.economics, self.engine, self.experiment = economics, engine, experiment
        self.portfolios = {}
        self.legs = {}

    def bind(self, market, book, claim, mask, unit):
        identity = market, book, claim
        if identity not in self.legs:
            econ = self.economics.get(book)
            if econ is not None:
                require(econ.price_scale == 4 and 10**econ.quantity_scale == unit
                        and econ.payout.asset == econ.quote and econ.payout.amount.value == 1,
                        "passive economics")
            group = (asset_id(econ.quote), None) if econ else (None, market)
            if group not in self.portfolios:
                self.budget.charge(8192 + 3 * 5 * 64 * len(self.keys))
                self.portfolios[group] = tuple(Portfolio(self.keys) for _ in PATHS)
            self.budget.charge(4096 + 16 * len(self.keys))
            self.legs[identity] = Leg(market, book, claim, tuple(k in mask for k in self.keys),
                                       econ, unit, self.portfolios[group])
        return self.legs[identity]

    def fill(self, order, quantities, now, imputed):
        fees = [None] * 3
        for i, qty in enumerate(quantities):
            if not qty:
                continue
            fee = fees[i] = assess(self.engine, self.experiment, order, i, qty, now)
            order.indices[i] += 1
            pos = order.sign * qty * (SCALE // order.leg.unit)
            cash = -order.command.price * pos // UNIT
            order.leg.portfolios[i].reserve(order, -qty)
            order.leg.fill(i, now, pos, cash, fee, imputed)
        return fees

    def finish(self, now, emit):
        for (market, book, claim), leg in sorted(self.legs.items()):
            for i in range(3):
                leg.advance(i, now)
            emit("inventory", market=market, book=book, claim=claim, close=leg.close,
                 peak_abs=leg.peak_abs, integral=leg.integral, net_close=leg.net_close)
        for (asset, market), paths in sorted(self.portfolios.items(), key=lambda item: item[0][0] or ("", item[0][1])):
            summaries = [p.summary() for p in paths]
            emit("portfolio", asset=asset, market=market,
                 **{key: [s[key] for s in summaries] for key in summaries[0]})


def mark_totals():
    return {h: dict(horizon_ns=h, valid=zeros(), missing=zeros(), censored=zeros(),
                    spread=[None]*3, adverse=[None]*3, gross=[None]*3, net=[None]*3, net_qty=zeros())
            for h in HORIZONS}


@dataclass(slots=True)
class Mark:
    fill: int
    token: int
    sign: int
    price: int
    qty: list
    deltas: tuple
    mid0: int | None

    def sample(self, horizon, mid, reason, totals, emit):
        if mid is not None and self.token:
            mid = 2 * UNIT - mid
        base = self.mid0
        reason = reason or ("no_mid" if base is None or mid is None else "ok")
        bucket = {"ok": "valid", "no_mid": "missing"}.get(reason, "censored")
        values = {name: [None]*3 for name in ("spread", "adverse", "gross", "net")}
        for i, qty in enumerate(self.qty):
            if not qty:
                continue
            totals[bucket][i] += qty
            signed = self.sign * qty
            if base is not None:
                values["spread"][i] = signed * (base - 2 * self.price)
            if mid is not None:
                values["gross"][i] = signed * (mid - 2 * self.price)
                cash, pos = self.deltas[i]
                if cash is not None:
                    values["net"][i] = 2 * UNIT * cash + pos * mid
            if bucket == "valid":
                values["adverse"][i] = signed * (base - mid)
                for name, nums in values.items():
                    if nums[i] is not None:
                        totals[name][i] = (totals[name][i] or 0) + nums[i]
                if values["net"][i] is not None:
                    totals["net_qty"][i] += qty
        emit("mark", fill=self.fill, horizon_ns=horizon, mid0=base, mid=mid, reason=reason, **values)
