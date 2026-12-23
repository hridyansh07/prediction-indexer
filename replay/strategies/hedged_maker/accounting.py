"""FIFO lots and exact attribution for one path of one event (spec §5).

Integers only: quantity 10^-6, price 10^-4, money 10^-18. ``Ledger`` is incremental
and never scans outcomes until ``close``. ``reconcile`` recomputes a closed report
from raw fills and attempts and shares no arithmetic with it.

Results are floors under common normal resolution, not realized profit.
"""

from collections import Counter, deque
from dataclasses import dataclass
import hashlib
import json

from replay.streams.protocol import require

from .risk import CASH, FAMILIES, PRICE, SECOND, UNIT, VENUES, Leg, Vector, split

ON_TIME, LATE = 2 * SECOND, (5 * SECOND, 30 * SECOND)
MAX_LOTS = MAX_FLIGHTS = 10_000
STATES = ("normal", "refund", "half")
FEES = ("maker_fees", "hedge_fees", "exit_fees")
GROSS = ("spread", "adverse", "slippage", "unattributed")
MONEY_FIELDS = (*GROSS, "residual_floor", *FEES, "net")


@dataclass(slots=True)
class Lot:
    id: int
    leg: Leg
    price: int
    qty: int  # unresolved units, including committed ones
    t: int
    h0: int | None  # best executable hedge ask when filled
    bid0: int | None  # best local bid when filled
    imputed: bool
    clock: int  # hard-age origin, moved by capture recovery
    committed: int = 0
    late: tuple = (False, False)  # already late when its clock restarted


@dataclass(slots=True)
class Attempt:
    leg: Leg
    side: str
    stage: str
    lots: tuple
    unknown: bool = False


def share(total, sizes):
    """Split a fee by size; residual atoms go one each, first in first out."""
    whole = sum(sizes)
    parts = [total * size // whole for size in sizes]
    for i in range(total - sum(parts)):  # fewer than len(sizes), all of them positive
        parts[i] += 1
    return parts


class Quoting:
    """How the maker orders of one path rested and ended. A record only: no decision reads it."""

    def __init__(self):
        self.rows = {f: dict(rested=0, rested_ns=0, filled=0, cancelled=Counter(), rejected=Counter(),
                             censored=Counter()) for f in FAMILIES}

    def end(self, family, how, reason=None, rested_ns=None):
        """One order left: completely ``filled``, or ``how`` for ``reason``; null never reached the book."""
        row = self.rows[family]
        if how == "filled":
            row["filled"] += 1
        else:
            row[how][reason] += 1
        if rested_ns is not None:
            row["rested"] += 1
            row["rested_ns"] += rested_ns


class Ledger:
    def __init__(self, outcomes):
        self.outcomes = outcomes
        self.lots, self.attempts = {}, {}
        self.fifo = {}  # leg -> lots in fill order
        self.last = -1
        self.count = 0
        self.flights = 0
        # Money by (family, imputed); quantities and timings by family.
        self.money = {(f, i): Counter() for f in FAMILIES for i in (False, True)}
        self.tally = {f: Counter() for f in FAMILIES}
        self.by_order = {}  # filled order -> [family, qty]
        self.flags = set()  # orders ever flagged
        self.incomplete = set()
        self.cash = 0
        self.surviving = {}  # leg -> [units, own gross acquisition cost]

    # --- events ---

    def order(self, family):
        self.tally[family]["orders"] += 1

    def missed(self, family, qty):
        self.tally[family]["missed"] += qty

    def flag(self, order):
        """Count the order's whole filled size once, past and future fills included."""
        if order not in self.flags:
            self.flags.add(order)
            if order in self.by_order:
                family, qty = self.by_order[order]
                self.tally[family]["flagged"] += qty

    def unknown(self, family, attempt=None):
        """Exposure or execution is unknown to the end; its units stay pending."""
        self.incomplete.add(family)
        if attempt is not None:
            self.attempts[attempt].unknown = True

    def fill(self, id, now, order, leg, price, qty, fee, h0, bid0, imputed=False, flagged=False):
        """Create a lot. ``h0`` and ``bid0`` are native best prices, None when missing."""
        require(id > self.last and qty > 0 and 0 < price < PRICE and fee >= 0, "fill")
        require(self.count < MAX_LOTS, "lot limit")
        self.last, self.count = id, self.count + 1
        lot = self.lots[id] = Lot(id, leg, price, qty, now, h0, bid0, imputed, now)
        self.fifo.setdefault(leg, deque()).append(lot)
        cost = qty * price * CASH
        self.cash -= cost + fee
        self._survive(leg, qty, cost)
        self.money[leg.family, imputed]["maker_fees"] += fee
        tally = self.tally[leg.family]
        tally["filled"] += qty
        tally["imputed"] += imputed * qty
        self.by_order.setdefault(order, [leg.family, 0])[1] += qty
        if order in self.flags:
            tally["flagged"] += qty
        elif flagged:
            self.flag(order)

    def available(self, leg):
        return sum(x.qty - x.committed for x in self.fifo.get(leg, ()))

    def allocate(self, leg, qty):
        """Oldest uncommitted units of ``leg`` first, as [(lot, qty)] for ``attempt``."""
        result = []
        for lot in self.fifo.get(leg, ()):
            take = min(qty, lot.qty - lot.committed)
            if take:
                result.append((lot.id, take))
                qty -= take
            if not qty:
                return result
        require(False, "allocation exceeds uncommitted lots")

    def attempt(self, id, stage, leg, lots):
        """Commit lots of one leg to an IOC: SELL their own leg or BUY its complement."""
        require(id not in self.attempts and lots and len({x for x, _ in lots}) == len(lots), "attempt")
        require(stage in ("primary", "retry", "final", "flatten"), "stage")
        require(self.flights < MAX_FLIGHTS, "flight limit")
        own = self.lots[lots[0][0]].leg
        require(leg is own or self.outcomes.complement(leg, own), "attempt leg")
        rows = [(self.lots[lot], qty) for lot, qty in lots]
        require(all(x.leg is own and 0 < qty <= x.qty - x.committed for x, qty in rows),
                "units already committed")
        for x, qty in rows:
            x.committed += qty
        self.flights += 1
        self.attempts[id] = Attempt(leg, "SELL" if leg is own else "BUY", stage, tuple(lots))

    def result(self, id, now, taken, h1):
        """Settle an attempt with ``taken`` [(price, qty, fee)] best first, empty on a miss.

        ``h1`` is the native effective best just before arrival: ask to buy, bid to sell.
        Returns the units resolved per lot.
        """
        attempt = self.attempts[id]
        require(not attempt.unknown, "attempt is unknown")
        filled = sum(q for _, q, _ in taken)
        require(all(0 < p < PRICE and q > 0 and fee >= 0 for p, q, fee in taken), "taken levels")
        shares = split(attempt.lots, filled)
        del self.attempts[id]
        for lot, qty in attempt.lots:
            self.lots[lot].committed -= qty
        if not filled:
            return []
        shares = [(self.lots[lot], qty) for lot, qty in shares if qty]
        sell = attempt.side == "SELL"
        fees = share(sum(fee for *_, fee in taken), [qty for _, qty in shares])
        levels = deque((p, q) for p, q, _ in taken)
        for (lot, qty), fee in zip(shares, fees):
            gross, need = 0, qty
            while need:
                price, left = levels.popleft()
                take = min(need, left)
                gross += take * price * CASH
                need -= take
                if take < left:
                    levels.appendleft((price, left - take))
            self._resolve(lot, attempt, now, qty, gross, fee, h1, sell)
        return [(lot.id, qty) for lot, qty in shares]

    def restart(self, lots, broken, now):
        """Capture recovery: restart the adjusted clock of ``lots`` broken at ``broken``."""
        for id in lots:
            lot = self.lots[id]
            require(lot.t <= broken <= now, "restart time")
            lot.late = tuple(was or broken - lot.clock >= age for was, age in zip(lot.late, LATE))
            tally = self.tally[lot.leg.family]
            tally["restarts"] += 1
            tally["excluded_ns"] += now - lot.clock
            lot.clock = now

    # --- report ---

    def close(self, risk=None):
        """Summaries in moneyline, spread, total, event order, plus settlement digests.

        Callable at any time and does not change state. Units still open count as late
        at every horizon because the tape never shows them resolved.
        """
        with_all, key = self._attribute(True)
        without, _ = self._attribute(False)
        left = {f: Counter() for f in FAMILIES}
        for lot in self.lots.values():
            left[lot.leg.family]["pending"] += lot.committed
            left[lot.leg.family]["held"] += lot.qty - lot.committed
        # A flight still pending is unknown exposure even if nobody flagged it.
        incomplete = self.incomplete | {f for f in FAMILIES if left[f]["pending"]}
        rows = []
        for family in (*FAMILIES, "event"):
            members = FAMILIES if family == "event" else (family,)
            q = sum((self.tally[f] + left[f] for f in members), Counter())
            require(q["filled"] == q["paired"] + q["exited"] + q["held"] + q["pending"], "conservation")
            money = {name: sum(with_all[f][name] for f in members) for name in MONEY_FIELDS}
            net = money.pop("net")
            open_qty = q["held"] + q["pending"]
            row = dict(
                family=family, orders=q["orders"],
                filled_orders=sum(f in members for f, _ in self.by_order.values()),
                **{n: q[n] for n in ("filled", "imputed", "missed", "flagged", "paired", "on_time",
                                     "exited", "held", "pending")},
                **{n: q[n] + open_qty for n in ("late5", "late30", "raw5", "raw30")},
                restarts=q["restarts"], excluded_ns=q["excluded_ns"], overruns=0, blocks={}, **money,
                # Family floors share the event's minimizing key, so any unknown nulls them all.
                net=None if incomplete else net,
                without_imputed=sum(without[f]["net"] for f in members), conditional=net,
                peak_loss=None, peak_stress=None, peak_capital=None, voids=None,
                incomplete=bool(incomplete.intersection(members)))
            if risk is not None:
                row["overruns"] = sum(risk.overruns[f] for f in members)
                row["blocks"] = dict(sorted(sum((risk.blocks[f] for f in members), Counter()).items()))
            rows.append(row)
        vector = self._settlement(dict.fromkeys(VENUES, "normal"))
        require(min(vector) == rows[-1]["conditional"], "attribution does not equal the floor")
        rows[-1]["voids"] = self._voids(min(vector))
        if risk is not None:
            rows[-1].update(peak_loss=risk.peak_loss, peak_stress=risk.peak_stress,
                            peak_capital=[risk.peak_capital[v] for v in VENUES])
        expanded = [vector[i] for i in self.outcomes.of_key]
        return dict(summaries=rows, key=key, masks_sha256=self.outcomes.masks_sha256,
                    settlement_sha256=hashlib.sha256(json.dumps(expanded).encode()).hexdigest())

    # --- internals ---

    def _survive(self, leg, qty, cost):
        position = self.surviving.setdefault(leg, [0, 0])
        position[0] += qty
        position[1] += cost

    def _resolve(self, lot, attempt, now, qty, gross, fee, h1, sell):
        family = lot.leg.family
        money, tally = self.money[family, lot.imputed], self.tally[family]
        if sell:  # mark a sale as buying the complement at one minus the bid
            h0 = None if lot.bid0 is None else PRICE - lot.bid0
            h1 = None if h1 is None else PRICE - h1
            cost = qty * UNIT - gross
            self.cash += gross - fee
            self._survive(lot.leg, -qty, -qty * lot.price * CASH)
        else:
            h0, cost = lot.h0, gross
            self.cash -= gross + fee
            self._survive(attempt.leg, qty, gross)
        if h0 is None or h1 is None:
            money["unattributed"] += qty * (PRICE - lot.price) * CASH - cost
        else:
            money["spread"] += qty * (PRICE - lot.price - h0) * CASH
            money["adverse"] += qty * (h0 - h1) * CASH
            money["slippage"] += qty * h1 * CASH - cost
        money["exit_fees" if sell else "hedge_fees"] += fee
        tally["exited" if sell else "paired"] += qty
        raw, adjusted = now - lot.t, now - lot.clock
        if not sell and attempt.stage in ("primary", "retry") and raw <= ON_TIME:
            tally["on_time"] += qty
        for name, age, was in zip(("5", "30"), LATE, lot.late):
            tally["raw" + name] += (raw > age) * qty
            tally["late" + name] += (raw > age and (was or adjusted > age)) * qty
        lot.qty -= qty
        if not lot.qty:
            del self.lots[lot.id]
            self.fifo[lot.leg].remove(lot)

    def _attribute(self, imputed):
        """Family money at the event's first minimizing key, and that key."""
        lots = [x for x in self.lots.values() if imputed or not x.imputed]
        vector = Vector(self.outcomes.size)
        for x in lots:
            vector.add(x.leg, -x.qty * x.price * CASH, x.qty * UNIT)
        worst = vector.win.index(min(vector.win))
        result = {}
        for family in FAMILIES:
            money = Counter(self.money[family, False])
            if imputed:
                money.update(self.money[family, True])
            money["residual_floor"] = sum(
                x.qty * (UNIT * (x.leg.bits >> worst & 1) - x.price * CASH)
                for x in lots if x.leg.family == family)
            money["net"] = (sum(money[n] for n in GROSS) + money["residual_floor"]
                            - sum(money[n] for n in FEES))
            result[family] = money
        return result, self.outcomes.first[worst]

    def _settlement(self, states):
        vector = Vector(self.outcomes.size)
        vector.base = self.cash
        for leg, (qty, cost) in self.surviving.items():
            state = states[leg.venue]
            if state == "normal":
                vector.add(leg, 0, qty * UNIT)
            else:  # half is exact: UNIT is even
                vector.base += cost if state == "refund" else qty * UNIT // 2
        return [vector.base + x for x in vector.win]

    def _voids(self, normal):
        """[kalshi, polymarket, min, max, worst key, change of the floor from normal]."""
        rows = []
        for kalshi in STATES:
            for pm in STATES:
                vector = self._settlement(dict(kalshi=kalshi, polymarket=pm))
                low = min(vector)
                rows.append([kalshi, pm, low, max(vector),
                             self.outcomes.first[vector.index(low)], low - normal])
        return rows


def reconcile(keys, legs, fills, attempts, report, *, digests=True):
    """Recompute ``report`` from raw rows alone; raise ProtocolError on any difference.

    keys, legs   as given to ``Outcomes``: (venue, market, book, claim, family, wins)
    fills        [{id, leg, price, qty, fee, h0, bid0, imputed}]
    attempts     [{leg, side, lots: [(lot, qty)], taken: [(price, qty, fee)] | None, h1}]
    ``leg`` is (market, book, claim); ``taken`` None means pending or unknown.
    Independent on purpose: plain keys instead of classes, and quantity intervals
    instead of queues. Timings, orders and risk fields are not derivable here.
    ``digests=False`` is for closed ``maker.ndjson.zst`` summaries, which carry no digest
    or key; then ``legs`` must come from the pinned inputs, since a changed mask that
    leaves pairs, floors and void rows alone is invisible.
    """
    order = sorted(legs, key=lambda x: x[1:4])
    info = {tuple(x[1:4]): (x[0], x[4], frozenset(x[5])) for x in order}
    masks = [list(keys), [[*x[:5], [k for k in keys if k in x[5]]] for x in order]]

    def sha(value):
        return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()

    require(not digests or sha(masks) == report["masks_sha256"], "reconcile masks")
    lots = {f["id"]: f for f in fills}
    require(len(lots) == len(fills), "reconcile fill ids")
    names = ("moneyline", "spread", "total")
    out = {f: Counter() for f in names}
    clean = {f: Counter() for f in names}  # imputed lots and their legs removed
    done, busy = Counter(), Counter()
    held, held_cost, cash = Counter(), Counter(), 0

    def book(lot, field, amount):
        family = info[lot["leg"]][1]
        out[family][field] += amount
        if not lot["imputed"]:
            clean[family][field] += amount

    for f in fills:
        cash -= f["qty"] * f["price"] * 10**8 + f["fee"]
        held[f["leg"]] += f["qty"]
        held_cost[f["leg"]] += f["qty"] * f["price"] * 10**8
        book(f, "maker_fees", f["fee"])
        book(f, "filled", f["qty"])
    for a in attempts:
        if a["taken"] is None:
            for lot, qty in a["lots"]:
                busy[lot] += qty
            continue
        sell, total = a["side"] == "SELL", sum(q for _, q, _ in a["taken"])
        fee, start, charged, sizes = sum(x[2] for x in a["taken"]), 0, [], []
        for lot, asked in a["lots"]:
            same = lots[lot]["leg"] == a["leg"]
            mine, other = info[lots[lot]["leg"]][2], info[a["leg"]][2]
            require(same if sell else mine.isdisjoint(other) and len(mine) + len(other) == len(keys),
                    "reconcile pair")
            sizes.append(max(0, min(start + asked, total) - start))
            start += asked
        require(total <= start, "reconcile overfill")
        extra = fee - sum(fee * s // total for s in sizes) if total else 0
        start = 0
        for n, ((lot, _), size) in enumerate(zip(a["lots"], sizes)):
            if not size:
                continue
            charged.append(fee * size // total + (n < extra))
            at, gross, row = 0, 0, lots[lot]
            for price, qty, _ in a["taken"]:
                gross += max(0, min(start + size, at + qty) - max(start, at)) * price * 10**8
                at += qty
            start += size
            done[lot] += size
            h0, h1 = row["bid0"] if sell else row["h0"], a["h1"]
            matched = (gross if sell else size * 10**12 - gross) - size * row["price"] * 10**8
            if h0 is None or h1 is None:
                book(row, "unattributed", matched)
            else:
                # Native marks: a sale gains from its bid, a purchase from its ask.
                first = h0 - row["price"] if sell else 10**4 - row["price"] - h0
                drift = h1 - h0 if sell else h0 - h1
                book(row, "spread", size * first * 10**8)
                book(row, "adverse", size * drift * 10**8)
                book(row, "slippage", matched - size * (first + drift) * 10**8)
            book(row, "exit_fees" if sell else "hedge_fees", charged[-1])
            book(row, "exited" if sell else "paired", size)
            if sell:
                held[a["leg"]] -= size
                held_cost[a["leg"]] -= size * row["price"] * 10**8
        require(sum(charged) == fee, "reconcile fee shares")
        gross = sum(p * q for p, q, _ in a["taken"]) * 10**8
        cash += (gross if sell else -gross) - fee
        if not sell:
            held[a["leg"]] += total
            held_cost[a["leg"]] += gross
    require(all(done[x] + busy[x] <= f["qty"] for x, f in lots.items()), "reconcile lot quantity")

    def value(key, states=("normal", "normal")):
        total = cash
        for leg, qty in held.items():
            state = states[info[leg][0] == "polymarket"]
            total += (held_cost[leg] if state == "refund" else qty * 10**12 // 2 if state == "half"
                      else qty * 10**12 if key in info[leg][2] else 0)
        return total

    values = [value(k) for k in keys]
    floor = min(values)
    require(not digests or report["key"] == keys[values.index(floor)], "reconcile key")
    require(not digests or hashlib.sha256(json.dumps(values).encode()).hexdigest()
            == report["settlement_sha256"], "reconcile settlement")
    rows = {r["family"]: r for r in report["summaries"]}
    event = rows["event"]
    require(event["conditional"] == floor, "reconcile net")
    for target, skip in ((out, False), (clean, True)):
        rest = [(info[f["leg"]], f["qty"] - done[f["id"]], f["price"]) for f in fills
                if not (skip and f["imputed"])]
        paid = {k: sum(q for (_, _, wins), q, _ in rest if k in wins) for k in keys}
        worst = min(keys, key=paid.get)
        for (_, family, wins), qty, price in rest:
            target[family]["residual_floor"] += qty * (10**12 * (worst in wins) - price * 10**8)
        for money in target.values():
            money["net"] = (sum(money[n] for n in ("spread", "adverse", "slippage", "unattributed",
                                                    "residual_floor"))
                            - money["maker_fees"] - money["hedge_fees"] - money["exit_fees"])
    fields = ("filled", "paired", "exited", "spread", "adverse", "slippage", "unattributed",
              "residual_floor", "maker_fees", "hedge_fees", "exit_fees")
    for family, members in [(f, (f,)) for f in names] + [("event", names)]:
        row = rows[family]
        for name in fields:
            require(row[name] == sum(out[f][name] for f in members), f"reconcile {family} {name}")
        net = sum(out[f]["net"] for f in members)
        require(row["conditional"] == net and row["net"] in (net, None), f"reconcile {family} net")
        require((row["net"] is None) == any(rows[f]["incomplete"] for f in names),
                f"reconcile {family} incomplete")
        require(row["without_imputed"] == sum(clean[f]["net"] for f in members),
                f"reconcile {family} without imputed")
        pending = sum(q for lot, q in busy.items() if info[lots[lot]["leg"]][1] in members)
        require(row["pending"] == pending and row["filled"] - row["paired"] - row["exited"]
                == row["held"] + row["pending"], f"reconcile {family} conservation")
        require(row["imputed"] == sum(f["qty"] for f in fills
                                      if f["imputed"] and info[f["leg"]][1] in members),
                f"reconcile {family} imputed")
    for n, row in enumerate(event["voids"]):
        states = tuple(("normal", "refund", "half")[i] for i in divmod(n, 3))
        values = [value(k, states) for k in keys]
        low = min(values)
        require(row == [*states, low, max(values), keys[values.index(low)], low - floor],
                "reconcile void stress")
    require(len(event["voids"]) == 9, "reconcile void count")
