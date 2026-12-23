"""Hedged maker V1 output (HEDGED_MAKER_V1 §7): one writer and one strict reader.

The reader imports no policy code. It checks closed schemas, order, references,
size conservation and the arithmetic visible in the rows. ``reconciler`` adds the
independent money check against the outcome keys of the pinned prepared snapshot.

Units: a row's price is native 10^-4 atoms and its quantity is the native atoms of
its own book; every summary quantity and every amount (fees included) is scale 18.
"""

from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from analysis.claims import claim_id
from replay.economic_sdk import bounds
from replay.economic_sdk.framing import finish_frame
from replay.economic_sdk.outcomes import outcome_scope
from replay.economic_sdk.reader import read_json, signed
from replay.economic_sdk.storage import evidence_identity, stored_lines
from replay.preparation import digest, encoded, sha
from replay.strategy_sdk import LineWriter
from replay.streams.protocol import array, choice, decode, obj, require, text, uint
from replay.supervisor import write_bytes_durable

from .accounting import MAX_LOTS, reconcile as reconcile_money

ROWS, MANIFEST = "maker.ndjson", "maker.json"
MANIFEST_FIELDS = "version protocol_sha256 event_id shape_id direction scenario maker_ns hedge_ns stream"
MS, SECOND = 10**6, 10**9
BASE = (100 * MS, 100 * MS)
CELLS = (BASE, (250 * MS, 100 * MS), (100 * MS, 250 * MS), (250 * MS, 250 * MS), (500 * MS, 500 * MS))
DIRECTIONS = {"make_pm": ("polymarket", "kalshi"), "make_k": ("kalshi", "polymarket")}  # maker, hedge
SCENARIOS = ("on", "off")
PATHS = ("P", "N", "O")
MODES = ("policy", "unhedged")
FAMILIES = ("moneyline", "spread", "total", "event")
MARKET_TYPES = {"moneyline_2way": "moneyline", "point_spread": "spread", "total_points": "total"}
VOID_STATES = ("normal", "refund", "half")
STAGES = "primary retry final flatten"
REASONS = ("route grid minimum book stale delay fee depth margin occupied quantity capital loss "
           "deadline partial miss unknown stop end ok")
ENDINGS = ("cancelled", "rejected", "censored")  # besides filled
HORIZONS = (SECOND, 5 * SECOND, 30 * SECOND)
MARK_REASONS = "ok route book stale end"
ORDER = 10 * 10**18  # every maker order is ten contracts
HURDLE = 100         # the .01 per contract every quote had to clear
PRICE = 10**4
UNIT18 = 10**18
QUANTITY = {"kalshi": 10**16, "polymarket": 10**12}  # native quantity atom at scale 18
MAX_LEVELS = 20

COUNTS = "orders filled_orders filled imputed missed flagged paired on_time exited held pending".split()
TAILS = "late5 late30 raw5 raw30".split()
OTHER = "restarts excluded_ns overruns".split()
GROSS = "spread adverse slippage unattributed residual_floor".split()
FEES = "maker_fees hedge_fees exit_fees".split()
EVENT_ONLY = "peak_loss peak_stress peak_capital voids eligible".split()
BODIES = {
    "fill": "id market book claim price qty mode trade drop fee flags rested_ns hedge_best hedge_last h0 bid0",
    "attempt": "id lots stage book qty limit delay_ns due_ns reason",
    "result": "id filled remaining h0 h1 taken reason",
    "stop": "market lot reason observed limit",
    "breach": "market lot reason observed limit",
    "capital": "venue high end",
    "mark": "fill horizon_ns bid ask reason hedge_bid hedge_ask hedge_reason",
    "quoting": "family rested rested_ns filled cancelled rejected censored quote_blocks hedge_blocks",
    "coverage": "market family prints linked reason",
    "summary": " ".join(["family", *COUNTS, *TAILS, *OTHER, "blocks", *GROSS, *FEES,
                         "net without_imputed conditional", *EVENT_ONLY, "incomplete"]),
}


LAST = {"mark": 1, "quoting": 2, "summary": 3}  # after every other row of a path and time


def wire(value):
    """Integers become decimal strings; booleans, strings and null pass through."""
    if type(value) is int:
        return str(value)
    if isinstance(value, Mapping):
        return {k: wire(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [wire(v) for v in value]
    require(value is None or type(value) in (str, bool), "unsupported output value")
    return value


SIZES = frozenset(COUNTS + TAILS) - {"orders", "filled_orders"}


def quoting_bodies(quoting, risk):
    """One path's ``quoting`` rows. ``Risk.blocks`` counts every refusal; the hedges' share is apart."""
    def shown(counter):
        return dict(sorted((k, v) for k, v in counter.items() if v))
    for family in FAMILIES[:3]:
        row, hedges = quoting.rows[family], risk.hedge_blocks[family]
        yield {"family": family, **{k: shown(v) if k in ENDINGS else v for k, v in row.items()},
               "quote_blocks": shown(risk.blocks[family] - hedges), "hedge_blocks": shown(hedges)}


def summary_body(row, eligible):
    """A ledger summary (sizes in 10^-6 units) as the §7 body (sizes at scale 18)."""
    body = {name: value * 10**12 if name in SIZES else value for name, value in row.items()}
    return {**body, "eligible": eligible if row["family"] == "event" else None}


class MakerWriter:
    """Rows in §7 order, then one frame and the manifest last.

    ``coverage`` rows close the file with null path and mode.

    ``row`` returns the row number, which is a fill's lot ID. An interrupted
    write leaves its staging file and no manifest.
    """

    def __init__(self, directory, *, protocol_sha256, event_id, shape_id, direction, scenario,
                 maker_ns, hedge_ns):
        self.root = Path(directory)
        self.manifest = dict(version=1, protocol_sha256=protocol_sha256, event_id=event_id,
                             shape_id=shape_id, direction=direction, scenario=scenario,
                             maker_ns=str(maker_ns), hedge_ns=str(hedge_ns))
        _check_binding(self.manifest)
        for name in (MANIFEST, ROWS, ROWS + ".zst"):
            path = self.root / name
            require(not path.exists() and not path.is_symlink(), "existing output")
        self.lines = LineWriter(self.root / ROWS, max_bytes=bounds.MAX_BYTES,
                                max_records=bounds.MAX_ROWS, max_line_bytes=bounds.MAX_LINE)

    def row(self, t_ns, scope, path, mode, kind, body):
        require(kind in BODIES, "row kind")
        obj(body, BODIES[kind])
        n = self.lines.count
        self.lines.append(wire(dict(n=n, t_ns=t_ns, scope=scope, path=path, mode=mode,
                                    kind=kind, body=body)))
        return n

    def finish(self):
        manifest = {**self.manifest, "stream": finish_frame(self.lines)}
        payload = encoded(manifest) + b"\n"
        require(len(payload) <= bounds.MAX_METADATA, "manifest budget")
        write_bytes_durable(self.root / MANIFEST, payload)
        return manifest


@dataclass(frozen=True)
class Result:
    """One verified output. Summary bodies hold integers, keyed by (path, mode, family)."""

    manifest: dict
    manifest_sha256: str
    summaries: dict
    breaches: dict = field(default_factory=dict)      # path -> Counter(reason)
    unattributed_results: dict = field(default_factory=dict)  # path -> executed results without a mark
    filled_by_market: dict = field(default_factory=dict)  # path -> {market: size}
    coverage: dict = field(default_factory=dict)  # market -> (family, prints, linked, reason)
    capital: Callable = tuple  # iterates (t_ns, path, venue, high, end), never retained
    reconciled: bool = False
    quoting: dict = field(default_factory=dict)  # (path, family) -> body of integers

    @property
    def cell(self):
        return int(self.manifest["maker_ns"]), int(self.manifest["hedge_ns"])

    @property
    def key(self):
        m = self.manifest
        return m["event_id"], m["direction"], m["scenario"], self.cell


def _check_binding(value):
    require(type(value["version"]) is int and value["version"] == 1, "manifest version")
    sha(value["protocol_sha256"])
    text(value["event_id"])
    if value["shape_id"] is not None:
        text(value["shape_id"])
    choice(value["direction"], " ".join(DIRECTIONS))
    choice(value["scenario"], " ".join(SCENARIOS))
    require((uint(value["maker_ns"]), uint(value["hedge_ns"])) in CELLS, "latency cell")


def read_manifest(directory):
    path = Path(directory) / MANIFEST
    value = obj(read_json(path), MANIFEST_FIELDS)
    _check_binding(value)
    evidence_identity(ROWS, value["stream"], True)
    require(path.read_bytes() == encoded(value) + b"\n", "canonical manifest bytes")
    return value


def natural(value):
    n = signed(value)
    require(n >= 0, "unsigned integer")
    return n


def _nullable(check, value):
    return None if value is None else check(value)


def _price(value):
    price = uint(value)
    require(0 < price < PRICE, "price range")
    return price


def _mark(value):
    return uint(value, PRICE)


def _reference(value, now):
    require(type(value) is list and len(value) == 3, "evidence reference")
    require([uint(v) for v in value][2] <= now, "future evidence reference")


def _book(value):
    require(type(value) is list and len(value) == 2, "book")
    venue = text(value[0]).split(":")[0]
    choice(value[1], "outcome complement")
    require(venue in QUANTITY and len(value[0]) > len(venue) + 1, "book venue")
    return tuple(value), venue


class _Path:
    """Rows of one path, tracked at scale 18."""

    def __init__(self):
        self.orders = {}
        self.lots = {}       # fill row -> [time, book, open, reserved, hedge mark, local mark]
        self.terms = {}      # fill row -> terms of its order
        self.rested = {}     # order -> how long it had rested at its last fill
        self.unmarked = {}   # fill row -> horizons still to come
        self.last_mark = -1, -1, -1
        self.last_known, self.after_end = -1, None  # latest mark read, time of the unreadable ones
        self.quoting = {}
        self.refused = Counter()  # (maker market, reason) of attempts never sent
        self.attempts = {}   # open attempts
        self.last_attempt = 0
        self.markets = Counter()
        self.capital = {}    # venue -> [last time, peak]
        self.breaches = Counter()
        self.unattributed = 0
        self.stress_orders = set()
        self.order_filled = Counter()
        self.sums = Counter()
        self.in_time = 0     # upper bound on on_time: each lot timed from its own fill
        self.resolved = []   # (age, quantity)

    def flagged(self):
        return sum(self.order_filled[order] for order in self.stress_orders)


# Passive §5 size screens and dust, as counted by the passive ledger's flagged_qty.
STRESS_FLAGS = frozenset("short_history dust flow_limit depth_limit print_limit book_cross".split())


class _Reader:
    def __init__(self, manifest):
        self.manifest = manifest
        self.maker, self.hedge = DIRECTIONS[manifest["direction"]]
        self.base = (int(manifest["maker_ns"]), int(manifest["hedge_ns"])) == BASE
        self.hedge_ns = int(manifest["hedge_ns"])
        self.paths = {p: _Path() for p in PATHS}
        self.summaries = {}
        self.order = self.end = None
        self.scope = 0
        self.coverage = {}
        self.tape = -1, {}   # one time: (market, book, claim) -> displayed prices, equal for every path
        self.reserved = {}   # (path, attempt) -> [[lot, size]]
        self.expected = [(p, m, f) for p in PATHS
                         for m in (MODES if self.base else MODES[:1]) for f in FAMILIES]

    def row(self, n, value):
        obj(value, "n t_ns scope path mode kind body")
        require(uint(value["n"]) == n, "contiguous rows")
        now, scope = uint(value["t_ns"]), uint(value["scope"])
        if value["kind"] == "coverage":
            require(value["path"] is None and value["mode"] is None, "coverage is path independent")
            require(len(self.summaries) == len(self.expected) and (now, scope) == (self.end, self.scope),
                    "coverage after summaries")
            self.cover(obj(value["body"], BODIES["coverage"]))
            return
        require(not self.coverage, "row after coverage")
        path = choice(value["path"], " ".join(PATHS))
        mode = choice(value["mode"], " ".join(MODES))
        kind = choice(value["kind"], " ".join(BODIES))
        summary = kind == "summary"
        order = now, PATHS.index(path), MODES.index(mode), LAST.get(kind, 0)
        require(self.order is None or order >= self.order, "row order")
        require(scope >= self.scope, "scope order")
        self.order, self.scope = order, scope
        body = obj(value["body"], BODIES[kind])
        if summary:
            self.summary(now, path, mode, body)
            return
        require(mode == "policy", "unhedged control has summaries only")
        require(self.end is None or now == self.end, "row after summaries")
        getattr(self, kind if kind != "breach" else "stop")(n, now, self.paths[path], body, kind)

    def fill(self, n, now, path, body, _):
        require(self.manifest["shape_id"] is not None, "fill without an outcome shape")
        order = uint(body["id"])
        require(order > 0, "order identity")
        book, venue = _book(body["book"])
        require(venue == self.maker, "maker venue")
        market = text(body["market"])
        rested, price = _nullable(uint, body["rested_ns"]), _price(body["price"])
        best, last = _price(body["hedge_best"]), _price(body["hedge_last"])
        require(best <= last and price + best <= PRICE - HURDLE, "quoted hedge")
        require(rested is None or rested <= now, "rest time")
        terms = market, book, text(body["claim"]), price, best, last, None if rested is None else now - rested
        require(path.orders.setdefault(order, terms) == terms, "order terms changed")
        qty = uint(body["qty"]) * QUANTITY[venue]
        require(qty > 0, "positive fill")
        imputed = choice(body["mode"], "at through imputed") == "imputed"
        require(imputed or rested is not None, "fill before the order rested")
        for name in ("trade", "drop"):
            require((body[name] is None) == imputed, "fill evidence")
            if not imputed:
                _reference(body[name], now)
        fee = natural(body["fee"])
        flags = array(body["flags"])
        require(all(type(f) is str and f for f in flags) and flags == sorted(set(flags)), "fill flags")
        if STRESS_FLAGS.intersection(flags):
            path.stress_orders.add(order)
        path.order_filled[order] += qty
        require(path.order_filled[order] <= ORDER, "order size")
        require(len(path.lots) < MAX_LOTS, "lot limit")
        path.lots[n] = [now, book, qty, 0, _nullable(_mark, body["h0"]), _nullable(_mark, body["bid0"])]
        path.terms[n], path.unmarked[n], path.rested[order] = terms, set(HORIZONS), rested
        path.markets[market] += qty
        path.sums.update(filled=qty, imputed=qty if imputed else 0, maker_fees=fee)

    def attempt(self, n, now, path, body, _):
        identity = uint(body["id"])
        require(identity > path.last_attempt, "attempt identity order")
        path.last_attempt = identity
        lots = [uint(lot) for lot in array(body["lots"])]
        require(lots and lots == sorted(set(lots)) and all(lot in path.lots for lot in lots), "lot reference")
        source = path.lots[lots[0]][1]
        require(all(path.lots[lot][1] == source for lot in lots), "lots share one maker book")
        stage = choice(body["stage"], STAGES)
        if choice(body["reason"], REASONS) != "ok":
            path.refused[path.terms[lots[0]][0], body["reason"]] += 1
        book, venue = (None, self.hedge) if body["book"] is None else _book(body["book"])
        sale = book == source
        require(sale or venue == self.hedge, "attempt route")
        require(not sale or stage in ("final", "flatten"), "sale stage")
        qty = uint(body["qty"])
        require(qty > 0, "positive attempt")
        delay, due = _nullable(uint, body["delay_ns"]), _nullable(uint, body["due_ns"])
        require((delay is None) == (due is None), "attempt arrival")
        require(due is None or due == now + self.hedge_ns + delay, "attempt arrival")
        left, reserved = qty * QUANTITY[venue], []
        for lot in lots:
            state = path.lots[lot]
            take = min(left, state[2])
            require(take > 0, "attempt over-assigns lots")
            state[2] -= take
            state[3] += take
            left -= take
            reserved.append([lot, take])
        require(left == 0, "attempt over-assigns lots")
        self.reserved[PATHS[self.order[1]], identity] = reserved
        path.attempts[identity] = (book, venue, sale, stage, qty, _nullable(_price, body["limit"]), due, now, reserved)

    def result(self, n, now, path, body, _):
        attempt = path.attempts.pop(uint(body["id"]), None)
        require(attempt is not None, "result reference")
        book, venue, sale, stage, qty, limit, due, sent, reserved = attempt
        require(now >= sent, "result before attempt")
        reason = choice(body["reason"], REASONS)
        marks = array(body["h0"])
        require(len(marks) == len(reserved), "one origin mark per lot")
        marks = [_nullable(_mark, mark) for mark in marks] + [_nullable(_mark, body["h1"])]
        require(marks[:-1] == [path.lots[lot][5 if sale else 4] for lot, _ in reserved], "origin mark changed")
        filled, remaining = _nullable(uint, body["filled"]), _nullable(uint, body["remaining"])
        taken = array(body["taken"])
        require(len(taken) <= MAX_LEVELS, "walk levels")
        unit = QUANTITY[venue]
        if filled is None:
            require(remaining is None and not taken and reason in ("unknown", "end"), "unknown result")
            path.sums["pending"] += qty * unit
            return
        require(filled <= qty and remaining == qty - filled, "result quantity")
        require((reason == "ok") == (filled == qty) and (reason == "partial") == (0 < filled < qty),
                "result reason")
        total = fees = 0
        previous = None
        for level in taken:
            require(type(level) is list and len(level) == 3, "taken level")
            price, size, fee = _price(level[0]), uint(level[1]), natural(level[2])
            require(size > 0, "taken level")
            if sale:
                require((previous is None or price < previous) and (limit is None or price >= limit), "sale level")
            else:
                require((previous is None or price > previous) and (limit is None or price <= limit), "buy level")
            previous, total, fees = price, total + size, fees + fee
        require(total == filled, "taken quantity")
        if filled:
            require(book is not None and due is not None and now >= due, "execution before arrival")
            path.unattributed += None in marks
        path.sums.update({"exited" if sale else "paired": filled * unit,
                          "exit_fees" if sale else "hedge_fees": fees})
        left = filled * unit
        for lot, size in reserved:  # partials go to the oldest lot
            state = path.lots[lot]
            take = min(left, size)
            left -= take
            state[3] -= size
            state[2] += size - take
            if take:
                age = now - state[0]
                path.resolved.append((age, take))
                if stage in ("primary", "retry") and age <= 2 * SECOND:
                    path.in_time += take

    def stop(self, n, now, path, body, kind):
        if body["market"] is not None:
            text(body["market"])
        lot = _nullable(uint, body["lot"])
        require(lot is None or lot in path.lots, "lot reference")
        reason = choice(body["reason"], REASONS)
        observed, limit = _nullable(natural, body["observed"]), _nullable(natural, body["limit"])
        if kind == "breach":
            require(observed is not None and limit is not None and observed > limit, "breach exceeds its limit")
            path.breaches[reason] += 1

    def capital(self, n, now, path, body, _):
        venue, high, end = _capital(body)
        last, peak = path.capital.get(venue, (-1, 0))
        require(now > last, "one capital row per venue and time")
        require(end <= high, "capital high")
        path.capital[venue] = now, max(peak, high)

    def mark(self, n, now, path, body, _):
        """Displayed prices one horizon after a fill, or at the end when the event ended first."""
        lot, horizon = uint(body["fill"]), uint(body["horizon_ns"])
        require(horizon in path.unmarked.get(lot, ()), "mark reference")
        path.unmarked[lot].remove(horizon)
        if not path.unmarked[lot]:
            del path.unmarked[lot]
        require((now, lot, horizon) > path.last_mark, "mark order")
        path.last_mark = now, lot, horizon
        due, sides = path.lots[lot][0] + horizon, []
        for prefix in ("", "hedge_"):
            reason = choice(body[prefix + "reason"], MARK_REASONS)
            bid, ask = (_nullable(_mark, body[prefix + name]) for name in ("bid", "ask"))
            require(reason == "ok" or bid is ask is None, "unreadable mark")
            require(bid is None or ask is None or bid < ask, "crossed mark")
            sides.append((bid, ask, reason))
        require((sides[0][2] == "end") == (sides[1][2] == "end"), "mark after the end")
        if sides[0][2] == "end":
            require(due >= now and path.after_end in (None, now), "mark time")
            path.after_end = now
        else:
            require(due == now, "mark time")
            path.last_known = now
            if self.tape[0] != now:
                self.tape = now, {}
            require(self.tape[1].setdefault(path.terms[lot][:3], sides[0]) == sides[0], "marks differ between paths")

    def quoting(self, n, now, path, body, _):
        family = choice(body["family"], " ".join(FAMILIES[:3]))
        require(len(path.quoting) < 3 and family == FAMILIES[len(path.quoting)], "quoting order")
        require(self.end in (None, now), "quoting time")
        self.end = now
        row = {"family": family, **{k: uint(body[k]) for k in ("rested", "rested_ns", "filled")}}
        for key in (*ENDINGS, "quote_blocks", "hedge_blocks"):
            counts = body[key]
            known = {*REASONS.split(), *(("recovery",) if key in ENDINGS else ())}
            require(type(counts) is dict and counts.keys() <= known, "quoting reasons")
            row[key] = {reason: uint(counts[reason]) for reason in counts}
            require(all(row[key].values()), "quoting counters omit zeroes")
        path.quoting[family] = row

    def quoted(self, name, path):
        """Order endings, resting time and refusals against the fills, attempts and summaries."""
        full, floor, resting, refused, total = (Counter() for _ in range(5))
        for order, terms in path.orders.items():
            family, rested = self.coverage[terms[0]][0], path.rested[order]
            full[family] += path.order_filled[order] == ORDER
            floor[family] += rested or 0
            resting[family] += rested is not None
        for (market, reason), count in path.refused.items():
            refused[self.coverage[market][0], reason] += count
        for family in FAMILIES[:3]:
            row, summary = path.quoting[family], self.summaries[name, "policy", family]
            ended = row["filled"] + sum(sum(row[key].values()) for key in ENDINGS)
            require(ended == summary["orders"], "every order ends once")
            require(row["filled"] == full[family], "completely filled orders")
            require(resting[family] <= row["rested"] <= summary["orders"] - sum(row["rejected"].values()),
                    "rested orders")
            require(row["rested_ns"] >= floor[family] and (row["rested"] or not row["rested_ns"]), "resting time")
            blocks = Counter(row["quote_blocks"])
            blocks.update(row["hedge_blocks"])
            require(blocks == summary["blocks"], "refusals by side")
            require(all(count <= row["hedge_blocks"].get(reason, 0)
                        for (f, reason), count in refused.items() if f == family), "refused attempts")
            total.update(blocks)
        require(total == self.summaries[name, "policy", "event"]["blocks"], "refusals by side")

    def cover(self, body):
        market = text(body["market"])
        require(not self.coverage or market > next(reversed(self.coverage)), "coverage order")
        family = _nullable(lambda v: choice(v, " ".join(FAMILIES[:3])), body["family"])
        reason = _nullable(text, body["reason"])
        prints, linked = _nullable(uint, body["prints"]), _nullable(uint, body["linked"])
        if reason is None:
            require(market.split(":")[0] in QUANTITY and family is not None and prints is not None
                    and linked is not None and linked <= prints, "admitted coverage")
        else:
            require(prints is None and linked is None, "excluded coverage")
        self.coverage[market] = family, prints, linked, reason

    def finish(self):
        require(len(self.summaries) == len(self.expected), "missing summary")
        admitted = {m for m, row in self.coverage.items() if row[3] is None}
        for path in self.paths.values():
            require(all(m in admitted and m.split(":")[0] == self.maker for m in path.markets),
                    "filled market is not covered")
        for name, path in self.paths.items():
            self.quoted(name, path)
        events = [s for key, s in self.summaries.items() if key[2] == "event"]
        require(len({s["eligible"] for s in events}) == 1, "one eligibility per event")
        if events[0]["eligible"]:
            require({m.split(":")[0] for m in admitted} == set(QUANTITY), "eligible without a route")
        else:
            require(not any(s["orders"] or s["incomplete"] for s in events), "ineligible event acted")

    def summary(self, now, path, mode, body):
        require(len(self.summaries) < len(self.expected), "extra summary")
        family = choice(body["family"], " ".join(FAMILIES))
        require((path, mode, family) == self.expected[len(self.summaries)], "summary order")
        require(self.end in (None, now), "summary time")
        self.end = now
        event = family == "event"
        s = {"family": family}
        for name in COUNTS + TAILS + OTHER + FEES:
            s[name] = natural(body[name])
        for name in GROSS + ["conditional"]:
            s[name] = signed(body[name])
        s["net"] = _nullable(signed, body["net"])
        s["without_imputed"] = _nullable(signed, body["without_imputed"])
        blocks = body["blocks"]
        require(type(blocks) is dict and blocks.keys() <= set(REASONS.split()), "block counters")
        s["blocks"] = {name: uint(blocks[name]) for name in blocks}
        require(all(s["blocks"].values()), "block counters omit zeroes")
        require(type(body["incomplete"]) is bool, "incomplete flag")
        s["incomplete"] = body["incomplete"]

        require(s["filled"] == s["paired"] + s["exited"] + s["held"] + s["pending"], "size conservation")
        require(s["filled_orders"] <= s["orders"] and s["filled_orders"] <= s["filled"]
                and (s["filled"] == 0) == (s["filled_orders"] == 0), "filled orders")
        require(max(s["imputed"], s["flagged"], s["late5"], s["raw5"]) <= s["filled"]
                and s["on_time"] <= s["paired"], "filled subset")
        require(s["late30"] <= s["late5"] <= s["raw5"] and s["late30"] <= s["raw30"] <= s["raw5"], "tail order")
        require(s["conditional"] == sum(s[k] for k in GROSS) - sum(s[k] for k in FEES), "net attribution")
        require(s["incomplete"] or not s["pending"], "pending exposure is incomplete")
        if event:
            s["peak_loss"], s["peak_stress"] = natural(body["peak_loss"]), natural(body["peak_stress"])
            require(s["peak_loss"] <= s["peak_stress"], "stress peak")
            capital = array(body["peak_capital"])
            require(len(capital) == 2, "capital by venue")
            s["peak_capital"] = tuple(natural(v) for v in capital)  # Kalshi, Polymarket
            s["voids"] = self.voids(body["voids"], s["conditional"])
            require(type(body["eligible"]) is bool, "eligible flag")
            s["eligible"] = body["eligible"]
        else:
            for name in EVENT_ONLY:
                require(body[name] is None, "event-only summary field")
                s[name] = None
        self.summaries[path, mode, family] = s
        if event:
            self.close(now, path, mode, s)

    def voids(self, value, normal):
        """Nine [kalshi,polymarket,min,max,worst key,change], Kalshi-major."""
        require(type(value) is list and len(value) == 9, "nine void stresses")
        result = []
        for n, row in enumerate(value):
            require(type(row) is list and len(row) == 6, "void stress")
            states = [VOID_STATES[i] for i in divmod(n, 3)]
            require(row[:2] == states, "void stress order")
            require((row[4] is None) == (self.manifest["shape_id"] is None), "worst key")
            low, high, key, change = signed(row[2]), signed(row[3]), _nullable(text, row[4]), signed(row[5])
            require(low <= high and change == low - normal, "void stress arithmetic")
            result.append((*states, low, high, key, change))
        require(result[0][2] == normal, "normal void stress")
        return tuple(result)

    def close(self, now, path, mode, event):
        families = [self.summaries[path, mode, f] for f in FAMILIES[:3]]
        for name in COUNTS + TAILS + GROSS + FEES + ["conditional"]:
            require(event[name] == sum(f[name] for f in families), "family sum: " + name)
        require(event["incomplete"] == any(f["incomplete"] for f in families), "event completeness")
        # Family floors share the event's minimizing key, so unknown exposure nulls every net.
        for row in (*families, event):
            require(row["net"] == (None if event["incomplete"] else row["conditional"])
                    and (row["without_imputed"] is not None or event["incomplete"]), "net completeness")
        state = self.paths[path]
        if mode == "unhedged":
            policy = self.summaries[path, "policy", "event"]
            for name in ("orders", "filled_orders", "filled", "imputed", "missed", "flagged", "maker_fees"):
                require(event[name] == policy[name], "inherited lots: " + name)
            require(event["held"] == event["filled"] and not any(
                event[k] for k in ("on_time", "hedge_fees", "exit_fees")), "unhedged control")
            return
        require(not state.attempts, "one result per attempt")
        require(not state.unmarked, "marks for every fill and horizon")
        require(state.after_end in (None, now) and state.last_known < now, "mark time")
        require(len(state.quoting) == 3, "missing quoting row")
        for name in ("filled", "imputed", "paired", "exited", "pending", *FEES):
            require(event[name] == state.sums[name], "row total: " + name)
        require(event["filled_orders"] == len(state.orders), "row total: filled_orders")
        require(event["flagged"] >= state.flagged(), "row total: flagged")
        require(event["peak_capital"] == tuple(state.capital.get(v, (0, 0))[1] for v in QUANTITY),
                "row total: peak_capital")
        require(event["on_time"] <= state.in_time, "row total: on_time")
        for name, limit in (("raw5", 5 * SECOND), ("raw30", 30 * SECOND)):
            late = sum(q for age, q in state.resolved if age > limit) + sum(
                lot[2] + lot[3] for lot in state.lots.values() if now - lot[0] > limit)
            require(event[name] >= late, "row total: " + name)


def read_result(directory, *, expected_protocol=None, reconcile=None):
    """Verify one output directory.

    ``reconcile`` is the independent §5 money check from ``reconciler``, called after
    the structure passed. Without it the evaluator refuses the result.
    """
    manifest = read_manifest(directory)
    require(expected_protocol is None or manifest["protocol_sha256"] == expected_protocol, "protocol binding")
    reader = _Reader(manifest)
    rows = []
    for n, payload in enumerate(stored_lines(Path(directory), ROWS, manifest["stream"], bounds.MAX_LINE)):
        value = decode(payload, bounds.MAX_LINE)
        require(encoded(value) + b"\n" == payload, "canonical row bytes")
        reader.row(n, value)
        if reconcile is not None and value["kind"] in ("fill", "attempt", "result"):
            rows.append(value)
    reader.finish()
    if reconcile is not None:
        reconcile(manifest, rows, reader)
    return Result(manifest, digest(manifest), reader.summaries,
                  {p: s.breaches for p, s in reader.paths.items()},
                  {p: s.unattributed for p, s in reader.paths.items()},
                  {p: dict(s.markets) for p, s in reader.paths.items()}, reader.coverage,
                  partial(capital_rows, directory, manifest), reconcile is not None,
                  {(p, f): row for p, s in reader.paths.items() for f, row in s.quoting.items()})


def _capital(body):
    # Signed: a completed sale is credited in full, so it can bring in more than is still in use.
    return choice(body["venue"], " ".join(QUANTITY)), signed(body["high"]), signed(body["end"])


def capital_rows(directory, manifest):
    """Stream the capital rows of an output already verified by ``read_result``."""
    for payload in stored_lines(Path(directory), ROWS, manifest["stream"], bounds.MAX_LINE):
        if b'"kind":"capital"' in payload:
            value = decode(payload, bounds.MAX_LINE)
            if value["kind"] == "capital":
                yield (uint(value["t_ns"]), value["path"], *_capital(value["body"]))


def outcome_legs(snapshot, shape):
    """(ordered keys, legs) of every masked two-way claim in ``shape``, over all scopes."""
    document = snapshot["outcomes"]["document"]
    families = {m["market_id"]: MARKET_TYPES.get(m["market_type"]) for m in document["markets"]}
    keys, legs = None, {}
    for index, scope in enumerate(snapshot["scopes"]):
        view = outcome_scope(snapshot, index)
        if shape not in view.spaces:
            continue
        keys = view.spaces[shape].keys
        for member in scope["members"]:
            market = member["market_id"]
            venue = market.split(":")[0]
            for book in member["books"]:
                book = book["instrument"], book["orientation"]
                leg = view.leg(book)
                if venue in QUANTITY and families.get(market) and leg and leg.shape_id == shape:
                    claim = claim_id(leg.keys, shape)
                    legs[market, book, claim] = venue, market, book, claim, families[market], leg.keys
    require(keys is not None, "outcome shape is not in the snapshot")
    return keys, list(legs.values())


def reconciler(snapshot):
    """The money check of one event, closed over its pinned prepared snapshot."""
    cache = {}

    def check(manifest, rows, reader):
        document, shape = snapshot.get("outcomes", {}).get("document"), manifest["shape_id"]
        # Without an outcomes document only the caller's snapshot pin names the event.
        require(document["event_id"] == manifest["event_id"] if document else shape is None,
                "snapshot event binding")
        if shape is None:
            require(not any(s[name] for s in reader.summaries.values() for name in GROSS + FEES),
                    "money without an outcome shape")
            return
        if shape not in cache:
            cache[shape] = outcome_legs(snapshot, shape)
        keys, legs = cache[shape]
        families = {leg[1]: leg[4] for leg in legs}
        for market, (family, _, _, reason) in reader.coverage.items():
            require(reason is not None or families.get(market) == family, "coverage family binding")
        for path in PATHS:
            fills, attempts = _money_rows(keys, legs, [r for r in rows if r["path"] == path], reader.reserved, path)
            for mode in MODES:
                if (path, mode, "event") in reader.summaries:
                    report = dict(summaries=[_ledger_row(reader.summaries[path, mode, f]) for f in FAMILIES])
                    reconcile_money(keys, legs, fills, attempts if mode == "policy" else [], report, digests=False)

    return check


def _units(size):
    require(size % 10**12 == 0, "size below 10^-6")
    return size // 10**12


def _ledger_row(summary):
    row = {name: _units(value) if name in SIZES else value for name, value in summary.items()}
    row["voids"] = row["voids"] and [list(v) for v in row["voids"]]
    return row


def _money_rows(keys, legs, rows, reserved, path):
    """Wire rows of one path as the inputs of ``accounting.reconcile``."""
    known = {leg[1:4]: leg for leg in legs}
    fills, attempts, sent = {}, [], {}
    for row in rows:
        body = row["body"]
        if row["kind"] == "fill":
            book = tuple(body["book"])
            leg = body["market"], book, body["claim"]
            require(leg in known, "fill claim is not in the snapshot")
            fills[int(row["n"])] = dict(
                id=int(row["n"]), leg=leg, price=int(body["price"]), fee=int(body["fee"]),
                h0=None if body["h0"] is None else int(body["h0"]),
                bid0=None if body["bid0"] is None else int(body["bid0"]),
                qty=_units(int(body["qty"]) * QUANTITY[known[leg][0]]), imputed=body["mode"] == "imputed")
        elif row["kind"] == "attempt":
            sent[body["id"]] = body
        else:
            order = sent[body["id"]]
            lots = reserved[path, int(body["id"])]
            own = fills[lots[0][0]]["leg"]
            sale = order["book"] is not None and tuple(order["book"]) == own[1]
            taken = None if body["filled"] is None else []
            leg = own
            if not sale and body["taken"]:
                other = set(keys) - known[own][5]
                match = [x for x in legs if x[2] == tuple(order["book"]) and x[5] == other]
                require(len(match) == 1, "hedge claim is not in the snapshot")
                leg = match[0][1:4]
            for price, qty, fee in body["taken"]:
                taken.append((int(price), _units(int(qty) * QUANTITY[known[leg][0]]), int(fee)))
            if taken is not None and not taken:
                continue  # a miss moves no money
            attempts.append(dict(leg=leg, side="SELL" if sale else "BUY", taken=taken,
                                 lots=[(lot, _units(size)) for lot, size in lots],
                                 h1=None if body["h1"] is None else int(body["h1"])))
    return list(fills.values()), attempts
