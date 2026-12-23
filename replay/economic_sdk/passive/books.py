"""Detach native ladders and stage a whole Risk cut before releasing evidence."""

from heapq import nlargest, nsmallest

from replay.economic_sdk.levels import LEVEL, _Mirror
from replay.streams.protocol import require

from .flow import UNIT


def key(value):
    return value["instrument"], value["orientation"]


def project(token, side, price):
    return (1 - side, UNIT - price) if token else (side, price)


def _change(mirror, op, budget):
    side = int(op["side"] == "ask")
    price = int(op["price"]["atoms"])
    levels = mirror.sides[side]
    old = levels.get(price, 0)
    change = op["change"]
    how = change["kind"]
    amount = 0 if how == "delete" else int(change["value"]["atoms"])
    if how == "increase":
        new = old + amount
    elif how == "decrease":
        new = old - amount
    else:
        require(how in ("set", "delete"), "passive change")
        new = amount
    require(new >= 0, "passive underflow")
    if new:
        if not old:
            budget.charge(LEVEL)
        levels[price] = new
        best = mirror.best[side]
        if best is None or (price < best if side else price > best):
            mirror.best[side] = price
    elif old:
        del levels[price]
        budget.release(LEVEL)
        if price == mirror.best[side]:
            mirror.settle(side)
    return side, price, old, new


class Pair:
    def __init__(self, keys, plans, budget):
        self.keys = keys
        self.plans = plans
        self.pm = plans[keys[0]]["venue"] == "polymarket"
        self.budget = budget
        self.books = _Mirror(), _Mirror()
        self.bases = set()
        self.healthy = False
        self.top = None, None

    def depth(self, side, price):
        if self.pm or side == 0:
            return self.books[0].sides[side].get(price, 0)
        return self.books[1].sides[0].get(UNIT - price, 0)

    def native_top(self, token):
        """(best bid, best ask) prices of one native book, None where absent."""
        bid, ask = self.top
        if token:
            bid, ask = (None if p is None else UNIT - p for p in (ask, bid))
        return bid, ask

    def ladder(self, token, ask, count=None):
        """Best-first (price, quantity) copies. Kalshi asks are the other book's bids."""
        if self.pm or not ask:
            levels = self.books[token].sides[ask].items()
        else:
            levels = ((UNIT - p, q) for p, q in self.books[1 - token].sides[0].items())
        if count is None:
            return sorted(levels, reverse=not ask)
        return (nsmallest if ask else nlargest)(count, levels)

    def mid(self):
        bid, ask = self.top
        return None if bid is None or ask is None else bid + ask

    def _agree(self):
        a, b = self.books
        for side, levels in enumerate(a.sides):
            other = b.sides[1 - side]
            if len(other) != len(levels) or any(other.get(UNIT - p) != q for p, q in levels.items()):
                return False
        return True

    def apply(self, cut, decisions, events, stats):
        """Return (break reason, staged observations). Never retain the cut."""
        anchor = set()
        fault = None
        operations = {}
        for token, decision in decisions.items():
            mirror = self.books[token]
            kind = decision["kind"]
            if kind == "operations":
                require(mirror.valid, "operations without passive base")
                operations[token] = iter(decision["operations"])
                continue
            require(kind in ("snapshot", "invalidation"), "passive decision")
            valid = kind == "snapshot"
            for side, name in enumerate(("bids", "asks")):
                levels = mirror.sides[side]
                rows = decision[name] if valid else ()
                self.budget.replace(len(levels) * LEVEL, len(rows) * LEVEL)
                fresh = {int(p): int(q) for p, q in rows}
                if self.healthy and levels != fresh:
                    fault = "anchor"
                levels.clear()
                levels.update(fresh)
                mirror.settle(side)
                require(levels == dict(cut.books[self.keys[token]].levels(name[:-1])),
                        "passive snapshot divergence")
            mirror.valid = valid
            if valid:
                anchor.add(token)
            else:
                fault = "invalid"
        changes = [], []
        staged = []
        for index, token, observation, value, trade in events:
            plan = self.plans[self.keys[token]]
            address = observation["reference"]["address"]
            if (observation["disposition"] != ("observed" if trade else "applied")
                    or address["lane"] != plan["lane"]):
                stats["skipped"] += 1
                continue
            clock = value.get("venue_time") or {}
            expected = ("trade_report" if trade else "book_update") if self.pm else "exchange_event"
            ns = clock.get("event_ns") if clock.get("event_kind") == expected else None
            if ns is not None:
                ns = int(ns)
            if trade:
                if (value["price"]["scale"] != plan["price_scale"]
                        or value["quantity"]["scale"] != plan["quantity_scale"]):
                    stats["skipped"] += 1
                    continue
                aggressor = value["aggressor"]
                # Kalshi prints are always in YES coordinates. PM prints are token-local.
                side, price = project(token if self.pm else 0, int(aggressor == "bid"),
                                      int(value["price"]["atoms"]))
                if aggressor not in ("bid", "ask"):
                    side = None
                staged.append((index, side, price, ns, token if self.pm else None,
                               int(value["quantity"]["atoms"]), None))
                continue
            if token not in operations:
                fault = "anchor"  # A snapshot subsumed this delta.
                continue
            op = next(operations[token], None)
            require(op is not None and key(op) == self.keys[token]
                    and all(op[f] == value[f] for f in ("side", "price", "change")),
                    "passive delta mapping")
            side, price, old, new = _change(self.books[token], op, self.budget)
            require(self.pm or side == 0, "Kalshi native ask")
            side, price = project(token, side, price)
            if self.pm:
                changes[token].append((address["canonical_seq"], side, price, old, new))
                if token:
                    continue
            if old > new:
                staged.append((index, side, price, ns, None, old - new, old))

        require(all(next(it, None) is None for it in operations.values()), "missing passive delta")
        for token in decisions:
            mirror, book = self.books[token], cut.books[self.keys[token]]
            require(mirror.valid == (book.validity == "usable") and mirror.top(0) == book.best_bid()
                    and mirror.top(1) == book.best_ask(), "passive top divergence")
        a, b = self.books
        require(self.pm or (not a.sides[1] and not b.sides[1]), "Kalshi ask ladder")
        bid = a.best[0]
        ask = a.best[1] if self.pm else (None if b.best[0] is None else UNIT - b.best[0])
        self.top = bid, ask
        if self.pm and changes[0] != changes[1]:
            fault = "mirror"
        if bid is not None and ask is not None and bid >= ask:
            fault = "invalid"
        if fault and self.healthy:
            self.bases.clear()
        if fault in ("invalid", "mirror"):
            self.bases.clear()
        self.bases.update(anchor)
        ready = len(self.bases) == 2 and a.valid and b.valid and fault not in ("invalid", "mirror")
        if ready and self.pm and anchor and not self._agree():
            ready, fault = False, "mirror"
            self.bases.clear()
        if not self.healthy or not ready or fault:
            stats["skipped"] += len(staged)
            staged.clear()
        self.healthy = ready
        return fault, staged
