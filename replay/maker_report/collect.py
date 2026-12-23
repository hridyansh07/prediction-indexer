"""Read one verified hedged maker run and regroup its rows for display.

Nothing here decides anything. ``read_result`` verifies the run, the strategy's own
reconciler checks its money and the strategy's own ``Ledger`` prices each maker order
with its hedges. The order totals must then add up to the verified summary exactly.
"""

from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from replay.economic_sdk import bounds
from replay.economic_sdk.storage import stored_lines
from replay.strategies.hedged_maker.accounting import FEES, GROSS, Ledger
from replay.strategies.hedged_maker.output import (FAMILIES, PATHS, QUANTITY, ROWS, STAGES, outcome_legs,
                                                   read_manifest, read_result, reconciler)
from replay.strategies.hedged_maker.risk import CASH, Outcomes
from replay.streams.protocol import ProtocolError, decode, require

UNITS = {venue: atom // 10**12 for venue, atom in QUANTITY.items()}  # native quantity atom in 10^-6 contracts
CAPITAL_BINS = 120
# Upper edges, inclusive, in ns. Two seconds is the on-time limit, five the hard age.
AGE_EDGES = tuple(int(s * 1000) * 10**6 for s in (.25, .5, 1, 2, 3, 5, 10, 30))
SIZES = "filled paired on_time exited held pending imputed".split()


def dec(value, scale=18):
    """The exact decimal string of ``value`` atoms, without trailing zeros."""
    if value is None:
        return None
    whole, part = divmod(abs(value), 10**scale)
    text = str(whole) + (f".{part:0{scale}d}".rstrip("0") if part else "")
    return "-" + text if value < 0 else text


class Event:
    """What every run of one game shares, taken from its pinned snapshot."""

    def __init__(self, event_id, snapshot):
        self.event_id, self.check = event_id, reconciler(snapshot)
        document = snapshot.get("outcomes", {}).get("document") or {}
        self.participants = [name for name in document.get("participants") or () if type(name) is str]
        window = snapshot.get("config") or {}
        self.start, self.end = (None if window.get(k) is None else int(window[k]) for k in ("start_ns", "end_ns"))
        self.markets = {m["market_id"]: m for m in document.get("markets", ())}
        self.legs = {}  # shape -> legs, then Outcomes over the legs a run used
        self.snapshot = snapshot

    def outcomes(self, shape, used):
        """Outcome classes over the used markets only; the pairing test needs no more."""
        if shape not in self.legs:
            self.legs[shape] = outcome_legs(self.snapshot, shape)
        keys, legs = self.legs[shape]
        return Outcomes(keys, [leg for leg in legs if leg[1] in used])

    def pairs(self, shape, admitted):
        """{market: the admitted market of the other venue with the same claims}."""
        if shape is None:
            return {}
        if shape not in self.legs:
            self.legs[shape] = outcome_legs(self.snapshot, shape)
        claims = {}
        for venue, market, _, claim, family, _ in self.legs[shape][1]:
            if market in admitted:
                claims.setdefault(market, (venue, family, set()))[2].add(claim)
        groups = {}
        for market, (venue, family, own) in sorted(claims.items()):
            groups.setdefault((family, frozenset(own)), {}).setdefault(venue, market)
        return {a: b for g in groups.values() if len(g) == 2 for a, b in (g.values(), list(g.values())[::-1])}


    def side(self, market, book):
        """What one share of ``book`` pays on, in the venue's own words, or None."""
        row = self.markets.get(market)
        labels = list(row.get("outcome_labels") or ()) if row and book else []
        if market and market.startswith("kalshi:"):
            return f'{"Yes" if book[1] == "outcome" else "No"}: {labels[0]}' if labels else None
        tokens = [f"polymarket:{token}" for token in row.get("subscription_ids") or ()] if row else []
        place = tokens.index(book[0]) if book and book[0] in tokens else len(labels)
        return labels[place] if place < len(labels) else None


@dataclass(frozen=True)
class Run:
    result: object
    episodes: dict  # path -> [episode], integers inside
    notices: dict   # path -> [(t_ns, kind, body)] stops and breaches
    capital: dict   # path -> {venue: [highest use per time bin]}


def read_run(root, event, protocol_sha256=None):
    """Verify one output directory and return it with its display rows."""
    seen = {}

    def check(manifest, rows, reader):
        event.check(manifest, rows, reader)
        seen.update(rows=rows, reserved=reader.reserved)

    try:
        result = read_result(root, expected_protocol=protocol_sha256, reconcile=check)
    except ProtocolError as error:
        if _predates(root):
            raise ProtocolError("results were written before fill observations existed: replay this game "
                                "with the current strategy") from error
        raise
    end, notices, used, marks = _timeline(root, result)
    require(event.end in (None, end), "run does not end with its snapshot window")
    start = end if event.start is None else event.start
    return Run(result, _episodes(seen["rows"], seen["reserved"], marks, event, result), notices,
               {p: {v: _binned(used[p, v], start, end) for v in QUANTITY} for p in PATHS})


def _predates(root):
    """Whether readable rows lack the closing ``quoting`` rows, which every current run has."""
    try:
        stream = read_manifest(root)["stream"]
        return not any(b'"kind":"quoting"' in line for line in stored_lines(Path(root), ROWS, stream, bounds.MAX_LINE))
    except (ProtocolError, OSError):
        return False


def _timeline(root, result):
    """(end, {path: stops and breaches}, {(path, venue): capital rows}, {fill row: {horizon: prices}})."""
    notices, capital, marks = {p: [] for p in PATHS}, {(p, v): [] for p in PATHS for v in QUANTITY}, {}
    for payload in stored_lines(Path(root), ROWS, result.manifest["stream"], bounds.MAX_LINE):
        if any(b'"kind":"%b"' % kind in payload for kind in (b"stop", b"breach", b"capital", b"mark")):
            row = decode(payload, bounds.MAX_LINE)
            now, body = int(row["t_ns"]), row["body"]
            if row["kind"] == "capital":
                capital[row["path"], body["venue"]].append((now, int(body["high"]), int(body["end"])))
            elif row["kind"] == "mark":
                marks.setdefault(int(body["fill"]), {})[int(body["horizon_ns"])] = tuple(
                    body[k] if k.endswith("reason") else body[k] and int(body[k])
                    for k in "bid ask reason hedge_bid hedge_ask hedge_reason".split())
            elif row["kind"] in ("stop", "breach"):
                notices[row["path"]].append((now, row["kind"], body))
    return int(decode(payload, bounds.MAX_LINE)["t_ns"]), notices, capital, marks


def _binned(rows, start, end):
    """The highest amount in use within each equal slice of the window, never an average."""
    bins, at, amount, span = [0] * CAPITAL_BINS, 0, 0, max(1, end - start)

    def carry(to):
        for i in range(at, to + 1):
            bins[i] = max(bins[i], amount)

    for now, high, close in rows:
        i = min(CAPITAL_BINS - 1, max(0, (now - start) * CAPITAL_BINS // span))
        carry(i)
        bins[i] = max(bins[i], high)
        at, amount = i, close
    carry(CAPITAL_BINS - 1)
    return bins


# -- maker orders and their hedges ------------------------------------------------------

def _episodes(rows, reserved, marks, event, result):
    """Every filled maker order with its hedges, per path, in order of first fill."""
    grouped = {p: [] for p in PATHS}
    for row in rows:
        grouped[row["path"]].append(row)
    shape = result.manifest["shape_id"]
    used = {m for m, row in result.coverage.items() if row[3] is None}
    outcomes = event.outcomes(shape, used) if rows else None
    done = {}
    for path, mine in grouped.items():
        done[path] = [_episode(path, n, part, reserved, marks, outcomes) for n, part in enumerate(_split(mine))]
        _reconcile(done[path], result, path)
    return done


def _split(rows):
    """Rows by maker order. Orders whose lots shared one hedge stay together."""
    parent, order_of, group_of = {}, {}, {}

    def find(x):
        while parent[x] != x:
            x = parent[x]
        return x

    for row in rows:
        body = row["body"]
        if row["kind"] == "fill":
            parent.setdefault(body["id"], body["id"])
            order_of[row["n"]] = body["id"]
        elif row["kind"] == "attempt":
            first, *rest = (find(order_of[lot]) for lot in body["lots"])
            for other in rest:
                parent[find(other)] = find(first)
            group_of[body["id"]] = first
    groups = {}
    for row in rows:
        root = find(row["body"]["id"] if row["kind"] == "fill" else group_of[row["body"]["id"]])
        groups.setdefault(root, []).append(row)
    return list(groups.values())


def _episode(path, number, rows, reserved, marks, outcomes):
    """Replay the rows of one maker order through the strategy's own ledger."""
    ledger = Ledger(outcomes)
    legs = {(leg.market, leg.book, leg.claim): leg for leg in outcomes.legs.values()}
    fills, attempts, times, resolved = [], {}, {}, []
    for row in rows:
        body, now = row["body"], int(row["t_ns"])
        if row["kind"] == "fill":
            n, own = int(row["n"]), legs[body["market"], tuple(body["book"]), body["claim"]]
            qty = int(body["qty"]) * UNITS[own.venue]
            h0, bid0, rested = (body[k] and int(body[k]) for k in ("h0", "bid0", "rested_ns"))
            ledger.fill(n, now, int(body["id"]), own, int(body["price"]), qty, int(body["fee"]), h0, bid0,
                        imputed=body["mode"] == "imputed")
            times[n] = now
            fills.append(dict(row=n, order=int(body["id"]), at=now, price=int(body["price"]), qty=qty,
                              fee=int(body["fee"]), mode=body["mode"], flags=body["flags"], hedge_ask=h0,
                              local_bid=bid0, rested=rested, quoted_hedge=int(body["hedge_best"]), marks=marks[n]))
        elif row["kind"] == "attempt":
            sale = body["book"] is not None and tuple(body["book"]) == own.book
            lots = [(lot, size // 10**12) for lot, size in reserved[path, int(body["id"])]]
            leg = own if sale else next(
                (x for x in legs.values() if body["book"] is not None and x.book == tuple(body["book"])
                 and outcomes.complement(x, own)), None)
            attempts[body["id"]] = dict(
                row=int(row["n"]), id=int(body["id"]), stage=body["stage"], side="SELL" if sale else "BUY",
                market=leg and leg.market, book=leg and leg.book, qty=sum(q for _, q in lots),
                limit=body["limit"] and int(body["limit"]), sent=now, due=body["due_ns"] and int(body["due_ns"]),
                hold=body["delay_ns"] and int(body["delay_ns"]),
                reason=body["reason"], lots=lots, leg=leg, result=None)
        else:
            sent = attempts[body["id"]]
            unit = sent["qty"] // (int(body["filled"]) + int(body["remaining"])) if body["filled"] is not None else None
            taken = [(int(p), int(q) * unit, int(fee)) for p, q, fee in body["taken"]]
            h1 = body["h1"] and int(body["h1"])
            if taken or body["filled"] is None:
                require(sent["leg"] is not None, "hedge leg is not in the snapshot")
                ledger.attempt(sent["id"], sent["stage"], sent["leg"], sent["lots"])
                if taken:
                    for lot, qty in ledger.result(sent["id"], now, taken, h1):
                        resolved.append((now - times[lot], qty, sent["side"]))
            sent["result"] = dict(at=now, h0=[mark and int(mark) for mark in body["h0"]], h1=h1, taken=taken,
                                  filled=None if body["filled"] is None else sum(q for _, q, _ in taken),
                                  reason=body["reason"])
    family = own.family
    money = {name: ledger.money[family, False][name] + ledger.money[family, True][name] for name in (*GROSS, *FEES)}
    size = {name: ledger.tally[family][name] for name in ("filled", "imputed", "paired", "on_time", "exited")}
    size["pending"] = sum(lot.committed for lot in ledger.lots.values())
    size["held"] = sum(lot.qty for lot in ledger.lots.values()) - size["pending"]
    return dict(
        number=number, family=family, market=own.market, book=own.book, hedge_market=next(
            (a["market"] for a in attempts.values() if a["side"] == "BUY" and a["market"]), None),
        opened=fills[0]["at"], closed=None if ledger.lots else max(a["result"]["at"] for a in attempts.values()),
        status=_status(size), money=money, result=sum(money[n] for n in GROSS) - sum(money[n] for n in FEES),
        open_cost=sum(lot.qty * lot.price for lot in ledger.lots.values()) * CASH, size=size, fills=fills,
        attempts=list(attempts.values()), resolved=resolved)


def _status(size):
    if size["pending"]:
        return "unknown"
    if size["held"]:
        return "held"
    if size["exited"]:
        return "mixed" if size["paired"] else "exited"
    return "hedged" if size["on_time"] == size["filled"] else "hedged_late"


def _reconcile(episodes, result, path):
    """Orders plus the unhedged floor must equal the verified summary, atom for atom."""
    for family in FAMILIES:
        summary = result.summaries[path, "policy", family]
        mine = [e for e in episodes if family in ("event", e["family"])]
        for name in (*GROSS, *FEES):
            require(sum(e["money"][name] for e in mine) == summary[name], "order money: " + name)
        for name in SIZES:
            require(sum(e["size"][name] for e in mine) * 10**12 == summary[name], "order size: " + name)
        require(sum(e["result"] for e in mine) + summary["residual_floor"] == summary["conditional"], "order net")


# -- figures over orders ----------------------------------------------------------------

def stage_table(episodes):
    """{(stage, side): Counter} of attempts, refusals, sizes and result reasons."""
    table = {}
    for episode in episodes:
        for a in episode["attempts"]:
            row = table.setdefault((a["stage"], a["side"]), dict(count=Counter(), results=Counter(), refused=Counter()))
            if a["reason"] != "ok":
                row["count"]["refused"] += 1
                row["refused"][a["reason"]] += 1
                continue
            row["count"].update(sent=1, requested=a["qty"], filled=a["result"]["filled"] or 0)
            row["results"][a["result"]["reason"]] += 1
    return table


def merge_stages(into, table):
    for key, row in table.items():
        target = into.setdefault(key, dict(count=Counter(), results=Counter(), refused=Counter()))
        for name, counter in row.items():
            target[name].update(counter)


def stage_rows(table):
    order = STAGES.split()
    return [dict(stage=stage, side=side.lower(), sent=row["count"]["sent"], refused=row["count"]["refused"],
                 requested=dec(row["count"]["requested"], 6), filled=dec(row["count"]["filled"], 6),
                 fill_rate=ratio(row["count"]["filled"], row["count"]["requested"]),
                 results=dict(sorted(row["results"].items())), refusals=dict(sorted(row["refused"].items())))
            for (stage, side), row in sorted(table.items(), key=lambda x: (order.index(x[0][0]), x[0][1]))]


def ratio(part, whole):
    """Six rounded places for display; the exact parts always travel beside it."""
    return None if not whole else dec((2 * part * 10**6 + whole) // (2 * whole), 6)


def hedge_time(resolved):
    """Size resolved by age of the lot, split into paired and sold back."""
    bins = [Counter() for _ in range(len(AGE_EDGES) + 1)]
    for age, qty, side in resolved:
        bins[bisect_left(AGE_EDGES, age)][side] += qty
    total, ages = sum(q for _, q, _ in resolved), sorted((age, qty) for age, qty, _ in resolved)

    def quantile(numerator, denominator):
        seen = 0
        for age, qty in ages:
            seen += qty
            if seen * denominator >= total * numerator:
                return dec(age, 9)

    edges = [0, *AGE_EDGES, None]
    return dict(resolved=dec(total, 6), median_s=quantile(1, 2), p95_s=quantile(95, 100), bins=[
        dict(over_s=dec(edges[i], 9), to_s=dec(edges[i + 1], 9), paired=dec(b["BUY"], 6), exited=dec(b["SELL"], 6))
        for i, b in enumerate(bins)])


def notice_row(t_ns, kind, body, start):
    """A stop or breach with its unit named, since the wire uses three."""
    unit = {"quantity": "contracts", "loss": "dollars", "capital": "dollars", "deadline": "seconds"}.get(body["reason"])
    scale = 9 if unit == "seconds" else 18
    observed, limit = (None if body[k] is None else dec(int(body[k]), scale) for k in ("observed", "limit"))
    return dict(kind=kind, at=dec(t_ns - start, 9), reason=body["reason"], unit=unit, observed=observed, limit=limit,
                market=body["market"], lot=body["lot"] and int(body["lot"]))
