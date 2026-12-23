"""Invented games for the report: fixed seeds, real writer, reader, ledger, risk and evaluator.

Nothing here comes from a market. Every game is named "Synthetic" and the report says so.
Each block and direction tells one story, so all three verdicts and every awkward case
appear: development make_pm clears every gate, development make_k loses money, held-out
make_pm has too little evidence and held-out make_k breaches a hard limit.
"""

import hashlib
import shutil
import tempfile
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path
from random import Random

from replay.preparation import encoded
from replay.strategies.hedged_maker.accounting import Ledger, Quoting
from replay.strategies.hedged_maker.evaluate import THRESHOLDS, Game, evaluate
from replay.strategies.hedged_maker.output import (BASE, CELLS, DIRECTIONS, FAMILIES, HORIZONS, HURDLE, LAST, MS, PATHS,
                                                   QUANTITY, SCENARIOS, SECOND, MakerWriter, outcome_legs,
                                                   quoting_bodies, summary_body)
from replay.strategies.hedged_maker.risk import (CASH, HARD_AGE, KALSHI_MAKER, KALSHI_MAKER_FREE, KALSHI_TAKER,
                                                 MARKET_QTY, MONEY, ORDER_QTY, PM_MAKER, PM_TAKER, QTY, Outcomes, Risk)

from .collect import Event, read_run
from .export import Report

CENT = MONEY // 100
LENGTH = 7200 * SECOND
SHAPE = "synthetic-shape"
SPORTS = ("basketball", "american_football", "ice_hockey", "soccer")
TAKER = {"kalshi": KALSHI_TAKER, "polymarket": PM_TAKER}
LINES = (("moneyline", "moneyline_2way", 0), ("spread", "point_spread", 1), ("total", "total_points", 2))
LABELS = {"moneyline": ("Home wins", "Away wins"), "spread": ("Home by over 3.5", "Away plus 3.5"),
          "total": ("Over 220.5", "Under 220.5")}
UNIT = {venue: atom // 10**12 for venue, atom in QUANTITY.items()}

# Chances of (clean, retry, final, flatten, late buy) after a fill, edge and drift in 10^-4 dollars.
STORIES = {
    ("development", "make_pm"): dict(orders=(6, 9), edge=(260, 480), drift=(-60, 90), mix=(90, 8, 1, 0, 1),
                                     imputed=.02),
    ("development", "make_k"): dict(orders=(5, 8), edge=(150, 330), drift=(20, 300), mix=(62, 18, 12, 4, 4),
                                    imputed=.03),
    ("held_out", "make_pm"): dict(orders=(0, 2), edge=(200, 420), drift=(-40, 160), mix=(80, 12, 6, 0, 2),
                                  imputed=.25),
    ("held_out", "make_k"): dict(orders=(3, 6), edge=(200, 420), drift=(-20, 200), mix=(78, 12, 6, 2, 2),
                                 imputed=.04),
}
# Why orders that nobody took left the book, and how often.
ENDS = ("ok margin depth stale book quantity miss".split(), (46, 34, 8, 5, 3, 2, 2))
KINDS = ("clean", "retry", "final", "flatten", "late")


def roster(development, held_out):
    games = {}
    for block, count, day in (("development", development, 19), ("held_out", held_out, 20)):
        for i in range(count):
            start = datetime(2026, 12, day, 17, tzinfo=UTC) + timedelta(minutes=30 * (i % 14))
            games[f"synthetic:{block}:{i + 1:02}"] = Game(f"synthetic:{block}:{i + 1:02}", SPORTS[i % 4], start, block)
    return games


def snapshot(game, number):
    """The smallest prepared snapshot the strategy's reconciler accepts, three matched lines."""
    keys = [f"outcome-{i}" for i in range(8)]
    claims, markets, members, books = [], [], [], []
    for family, kind, bit in LINES:
        wins = [k for i, k in enumerate(keys) if i >> bit & 1]
        ticker = f"SYNTHETIC-{number:02}-{family.upper()}"
        rows = {f"kalshi:{ticker}": [(f"kalshi:{ticker}", "outcome"), (f"kalshi:{ticker}", "complement")],
                f"polymarket:{9000 + number}{bit}": [
                    (f"polymarket:{9000 + number}{bit}{n}", "outcome") for n in (1, 2)]}
        for market, sides in rows.items():
            claims.append(dict(claim_id=market, outcome_keys=wins, space_shape_id=SHAPE))
            markets.append(dict(market_id=market, market_type=kind, outcome_labels=list(LABELS[family]),
                                subscription_ids=[i.partition(":")[2] for i, _ in sides]))
            members.append(dict(market_id=market, books=[dict(instrument=i, orientation=o) for i, o in sides]))
            books += [dict(instrument=i, orientation=o, market_id=market, status="MASKED", reason=None, claim_id=market,
                           space_shape_id=SHAPE, negated=bool(n)) for n, (i, o) in enumerate(sides)]
    start = int(game.start.timestamp()) * SECOND
    return dict(version=3, plans=[], config=dict(start_ns=str(start), end_ns=str(start + LENGTH)), outcomes=dict(
        provider="universe", document=dict(
            event_id=game.event_id, claims=claims, markets=markets,
            participants=[f"Synthetic {number:02} away", f"Synthetic {number:02} home"],
            spaces=[dict(space_shape_id=SHAPE, scope="full_game", coverage="EXHAUSTIVE", best_of=None,
                         outcome_keys=keys)])), scopes=[dict(members=members, outcome_books=books)])


def taker_fee(venue, price, qty):
    if venue == "polymarket":
        return -(-5 * qty * price * (10**4 - price) * CASH // (10**6 * 10**13)) * 10**13
    return -(-7 * qty * price * (10**4 - price) * CASH // (10**6 * CENT)) * CENT


def maker_fee(venue, scenario, price, qty):
    if venue == "polymarket" or scenario == "off":
        return 0
    return -(-175 * qty * price * (10**4 - price) * CASH // (10**8 * CENT)) * CENT


class Actor:
    """One path, driven through the real ledger and risk while recording its rows."""

    def __init__(self, outcomes, legs, direction, scenario, cell, path, start):
        self.maker, self.hedge = DIRECTIONS[direction]
        self.outcomes, self.legs, self.scenario, self.path = outcomes, legs, scenario, path
        self.post, self.lag, self.start, self.end = cell[0], cell[1], start, start + LENGTH
        self.slow = (cell[0] - 100 * MS) // (9 * MS) + (cell[1] - 100 * MS) // (6 * MS)  # drift from latency
        self.ledger, self.risk, self.quoting = Ledger(outcomes), Risk(outcomes), Quoting()
        self.open = {}  # order -> [family, resting since, hedge quoted, contracts left]
        self.control = Ledger(outcomes) if cell == BASE else None
        self.log, self.orders, self.lots, self.sent = [], 0, 0, 0
        self.bound = PM_MAKER if self.maker == "polymarket" else KALSHI_MAKER if scenario == "on" else KALSHI_MAKER_FREE

    def books(self):
        return [x for x in (self.ledger, self.control) if x]

    def emit(self, t, kind, body, lot=None):
        self.log.append([t, self.path, "policy", kind, body, lot])

    def drain(self, t):
        for e in self.risk.events:
            size = e["reason"] == "quantity"
            scale = 10**12 if size else 1
            self.emit(t, e["kind"], dict(market=e["market"] if size and e["limit"] == MARKET_QTY else None,
                                         lot=e["lot"], reason=e["reason"], observed=e["observed"] * scale,
                                         limit=e["limit"] * scale))
        self.risk.events.clear()

    def place(self, t, leg, price, cap, hedge):
        """Post ten contracts against a hedge at ``hedge``; None when a limit refuses them."""
        if self.risk.entry(self.orders + 1, t, leg, price, ORDER_QTY, self.bound, self.hedge, cap, TAKER[self.hedge]):
            return None
        self.orders += 1
        for ledger in self.books():
            ledger.order(leg.family)
        self.open[self.orders] = [leg.family, t + self.post, min(hedge, 10**4 - HURDLE - price), ORDER_QTY]
        return self.orders

    def cancel(self, t, order, reason):
        """The order leaves unfilled; ``miss`` means it crossed the book and never rested."""
        family, since, *_ = self.open.pop(order)
        if reason == "miss":
            self.risk.block(family, reason)
            self.quoting.end(family, "rejected", reason)
        else:
            self.quoting.end(family, "cancelled", reason, t - since)
        self.risk.terminate(order, t)
        self.drain(t)

    def fill(self, t, order, leg, price, qty, h0, bid0, later, imputed=False, flags=(), fee=None):
        """``later``: what happens to both prices after 1, 5 and 30 s, as in ``aftermath``."""
        self.lots += 1
        rest = self.open[order]
        fee = maker_fee(self.maker, self.scenario, price, qty) if fee is None else fee
        stress = bool({"depth_limit", "flow_limit"} & set(flags))
        for ledger in self.books():
            ledger.fill(self.lots, t, order, leg, price, qty, fee, h0, bid0, imputed=imputed, flagged=stress)
        self.risk.maker_fill(order, t, self.lots, qty, fee)
        self.emit(t, "fill", dict(id=order, market=leg.market, book=list(leg.book), claim=leg.claim, price=price,
                                  qty=qty // UNIT[self.maker], mode="imputed" if imputed else "at",
                                  trade=None if imputed else [self.lots, 0, t],
                                  drop=None if imputed else [self.lots, 1, t],
                                  fee=fee, flags=sorted(flags), rested_ns=t - rest[1], hedge_best=rest[2],
                                  hedge_last=rest[2], h0=h0, bid0=bid0), self.lots)
        for horizon, step in zip(HORIZONS, later, strict=True):
            self.emit(min(self.end, t + horizon), "mark", dict(
                fill=self.lots, horizon_ns=horizon, **shown(bid0, h0, step if t + horizon < self.end else "end")))
        rest[3] -= qty
        if not rest[3]:
            del self.open[order]
            self.quoting.end(leg.family, "filled", rested_ns=t - rest[1])
        self.drain(t)

    def ioc(self, t, stage, own, leg, limit, best, levels, *, unknown=False):
        """Send every open unit of ``own``; ``levels`` are (price, share of the request)."""
        qty = self.ledger.available(own)
        lots, venue = self.ledger.allocate(own, qty), leg.venue
        if self.risk.reduce(self.sent + 1, t, leg, limit, lots, TAKER[venue]):
            return t
        self.sent += 1
        self.ledger.attempt(self.sent, stage, leg, lots)
        due, left, taken = t + self.lag, qty, []
        self._attempt(t, stage, leg.book, qty // UNIT[venue], limit, 0, due, lots, "ok")
        name = "bid0" if leg is own else "h0"
        marks = [getattr(self.ledger.lots[lot], name) for lot, _ in lots]
        if unknown:
            self.ledger.unknown(own.family, self.sent)
            self._result(due, None, None, marks, None, [], "unknown")
            return due
        for n, (price, part) in enumerate(levels):
            size = left if part == 1 else qty * part // 100 // UNIT[venue] * UNIT[venue]
            taken.append((price, size, taker_fee(venue, price, size)))
            left -= size
        self.risk.result(self.sent, due, taken)
        self.ledger.result(self.sent, due, taken, best)
        self._result(due, (qty - left) // UNIT[venue], left // UNIT[venue], marks, best,
                     [[p, q // UNIT[venue], fee] for p, q, fee in taken],
                     "ok" if not left else "partial" if taken else "miss")
        self.drain(due)
        return due

    def refuse(self, t, stage, own, leg, reason):
        """A stage the policy could not send: an attempt and its empty result."""
        qty = self.ledger.available(own)
        lots, unit = self.ledger.allocate(own, qty), UNIT[leg.venue]
        self.sent += 1
        self.risk.block(own.family, reason, hedge=True)
        self._attempt(t, stage, leg.book, qty // unit, None, None, None, lots, reason)
        self._result(t, 0, qty // unit, [self.ledger.lots[lot].h0 for lot, _ in lots], None, [], reason)

    def _attempt(self, t, stage, book, qty, limit, delay, due, lots, reason):
        self.emit(t, "attempt", dict(id=self.sent, lots=[lot for lot, _ in lots], stage=stage, book=list(book), qty=qty,
                                     limit=limit, delay_ns=delay, due_ns=due, reason=reason))

    def _result(self, t, filled, remaining, h0, h1, taken, reason):
        self.emit(t, "result", dict(id=self.sent, filled=filled, remaining=remaining, h0=h0, h1=h1, taken=taken,
                                    reason=reason))

    def expire(self, t, own):
        """Five seconds without a hedge: the event stops for good."""
        self.risk.advance(t)
        lot = self.ledger.fifo[own][0]
        self.risk.latch(t, "deadline", None, lot.id, t - lot.clock, HARD_AGE)
        self.drain(t)

    def close(self, end, eligible):
        for venue, log in self.risk.capital.items():
            for t, high, last in log:
                self.emit(t, "capital", dict(venue=venue, high=high, end=last))
        for body in quoting_bodies(self.quoting, self.risk):
            self.emit(end, "quoting", body)
        for mode, ledger, risk in (("policy", self.ledger, self.risk), ("unhedged", self.control, None)):
            for row in ledger.close(risk)["summaries"] if ledger else ():
                if risk is None and row["family"] == "event":
                    row.update(peak_loss=0, peak_stress=0, peak_capital=[0, 0])
                self.log.append([end, self.path, mode, "summary", summary_body(row, eligible), None])


def shown(bid, ask, step):
    """Displayed prices of the bought token and of the hedge, one tick wide, ``step`` after a fill."""
    if type(step) is str:
        return dict(bid=None, ask=None, reason=step, hedge_bid=None, hedge_ask=None, hedge_reason=step)
    own, hedge = min(9800, max(100, bid + step[0])), min(9900, max(200, ask + step[1]))
    return dict(bid=own, ask=own + 100, reason="ok", hedge_bid=hedge - 100, hedge_ask=None if step[2] else hedge,
                hedge_reason="ok")


def aftermath(rng, against):
    """Both prices 1, 5 and 30 s after a fill, drifting against us; now and then nobody can tell."""
    own = hedge = 0
    steps = []
    for pull in (.5, 1, 1.4):
        own -= rng.randrange(-100, 101 + int(against * pull), 50)
        hedge += rng.randrange(-100, 101 + int(against * pull), 50)
        steps.append(rng.choice(("stale", "book")) if rng.random() < .05 else (own, hedge, rng.random() < .03))
    return steps


def opportunities(rng, story, active):
    """What the market offers one direction of one game, shared by all of its paths."""
    if not active:
        return []
    count = rng.randint(*story["orders"])
    slots = sorted(rng.sample(range(4, 116), count))
    return [dict(at=slot * 60 * SECOND + rng.randrange(40 * SECOND), family=rng.randrange(3), side=rng.randrange(2),
                 price=rng.randrange(2200, 7300, 100), edge=rng.randrange(*story["edge"], 10),
                 drift=rng.randrange(*story["drift"], 10), kind=rng.choices(KINDS, story["mix"])[0], luck=rng.random(),
                 split=rng.random() < .3, imputed=rng.random() < story["imputed"], slip=rng.random() < .35,
                 flagged=rng.random() < .05, stale=rng.random() < .04) for slot in slots]


def play(actor, offers, rng, extra):
    """Turn offers into orders, fills and hedges for one path. ``extra`` draws only observations."""
    pairs = {}
    for leg in actor.legs:
        if leg.venue == actor.maker:
            pairs.setdefault(leg.family, []).append(
                (leg, next(x for x in actor.legs if x.venue == actor.hedge and actor.outcomes.complement(x, leg))))
    reach = {"P": .62, "N": .86, "O": 1}[actor.path]
    fillers = 14 // max(1, len(offers))
    clock = actor.start + 60 * SECOND
    for family in FAMILIES[:3]:
        for reason, top in (("margin", 9000), ("stale", 1600), ("depth", 300), ("book", 700), ("grid", 60)):
            actor.risk.blocks[family][reason] += rng.randrange(top // 3, top)
    for offer in offers:
        own, other = pairs[FAMILIES[offer["family"]]][offer["side"]]
        t, price = actor.start + offer["at"], offer["price"]
        # Orders nobody took, posted and pulled between the ones that filled.
        step = (t - 8 * SECOND - clock) // (fillers + 1)
        for n in range(fillers if step > 4 * SECOND else 0):
            order = actor.place(clock + step * n, own, price, 10**4 - price, 10**4 - price - offer["edge"])
            if order:
                actor.cancel(clock + step * n + step * 3 // 4, order, extra.choices(*ENDS)[0])
        clock = max(clock, t + 15 * SECOND)
        if offer["luck"] > reach or actor.risk.stopped:
            continue
        ask = (10**4 - price - offer["edge"]) // 100 * 100 + (50 if actor.hedge == "polymarket" else 0)
        drift = (offer["drift"] + actor.slow) // 50 * 50
        ask, bid = max(200, ask), max(100, price - 100)
        order = actor.place(t - 2 * SECOND, own, price, 10**4 - price, max(100, ask - offer["waited"]))
        if order is None:
            continue
        for reason, top in (("depth", 9), ("margin", 5)):  # A hedge can be checked many times before one goes.
            for _ in range(extra.randrange(top)):
                actor.risk.block(own.family, reason, hedge=True)
        flags = ["depth_limit"] if offer["flagged"] else ["grid_assumed"]
        parts = [4 * QTY, 6 * QTY] if actor.maker == "kalshi" and offer["split"] else [ORDER_QTY]
        for qty in parts:
            actor.fill(t, order, own, price, qty, ask, bid, offer["later"], offer["imputed"], flags)
            t += 300 * MS if qty != parts[-1] else 0
        best = min(9700, max(200, ask + drift))
        hedge(actor, t, own, other, price, best, bid, offer)


def hedge(actor, t, own, other, price, best, bid, offer):
    """The four stages of §3 with the ending the offer asks for."""
    kind = offer["kind"]
    cap = min(9900, best + 400)
    levels = [(best, 60), (best + 100, 1)] if offer["slip"] else [(best, 1)]
    if kind == "unknown":
        actor.ioc(t, "primary", own, other, cap, best, [], unknown=True)
        return
    if offer["stale"]:
        actor.refuse(t, "primary", own, other, "stale")
    elif kind == "clean":
        actor.ioc(t, "primary", own, other, cap, best, levels)
        return
    else:
        t = actor.ioc(t, "primary", own, other, best, best, [(best, 60)] if kind == "retry" else [])
    t += 100 * MS
    if kind in ("clean", "retry"):
        actor.ioc(t, "retry", own, other, cap, best + 100, [(best + 100, 1)])
        return
    t = actor.ioc(t, "retry", own, other, best, best + 200, [])
    if kind == "late":
        actor.ioc(t, "final", own, other, min(9900, best + 500), best + 300, [(best + 300, 1)])
        return
    low = max(100, price - 300)
    if kind == "final":
        actor.ioc(t, "final", own, own, max(100, low - 100), low, [(low, 1)])
        return
    actor.ioc(t, "final", own, own, bid, max(100, bid - 200), [])
    t = actor.ledger.fifo[own][0].t + HARD_AGE
    actor.expire(t, own)
    low = max(100, price - 700)
    if kind == "held":  # Ninety-five units in a hundred go, the rest never finds a price.
        actor.ioc(t, "flatten", own, own, 100, low, [(low, 90)])
        for n in range(1, 5):
            actor.ioc(t + n * SECOND, "flatten", own, own, 100, 100, [])
        return
    actor.ioc(t, "flatten", own, own, 100, low, [(low, 1)])


def breach(actor):
    """Three nearly certain contracts at once, then fees far above their reservation."""
    t = actor.start + 600 * SECOND
    chosen = []
    for family in FAMILIES[:3]:
        own = next(x for x in actor.legs if x.venue == actor.maker and x.family == family)
        other = next(x for x in actor.legs if x.venue == actor.hedge and actor.outcomes.complement(x, own))
        order = actor.place(t - 2 * SECOND, own, 9800, 400, 100)
        chosen.append((order, own, other))
    for n, (order, own, _) in enumerate(chosen):
        actor.fill(t + (n + 1) * MS, order, own, 9800, ORDER_QTY, 100, 9700, [(0, 0, False)] * 3, fee=35 * CENT)
    for n, (_, own, other) in enumerate(chosen):
        actor.ioc(t + (n + 4) * MS, "primary", own, other, 400, 150, [(150, 1)])


def ordered(rows):
    """§7 order, then lot numbers replaced by the row numbers of their fills."""
    order = {p: n for n, p in enumerate(PATHS)}
    rows = sorted(rows, key=lambda r: (r[0], order[r[1]], r[2] == "unhedged", LAST.get(r[3], 0),
                                       (r[4]["fill"], r[4]["horizon_ns"]) if r[3] == "mark" else (0, 0)))
    number = {(r[1], r[5]): n for n, r in enumerate(rows) if r[5] is not None}
    for r in rows:
        if r[3] == "attempt":
            r[4]["lots"] = [number[r[1], lot] for lot in r[4]["lots"]]
        elif r[3] == "mark":
            r[4]["fill"] = number[r[1], r[4]["fill"]]
        elif r[3] in ("stop", "breach") and r[4]["lot"] is not None:
            r[4]["lot"] = number[r[1], r[4]["lot"]]
    return rows


def coverage(rng, snap, eligible, poor):
    rows = []
    for m in snap["outcomes"]["document"]["markets"]:
        market, venue = m["market_id"], m["market_id"].split(":")[0]
        family = next(f for f, kind, _ in LINES if kind == m["market_type"])
        if not eligible and venue == "polymarket":
            rows.append(dict(market=market, family=family, prints=None, linked=None, reason="unmatched"))
            continue
        prints = rng.randrange(4000, 90000) * 10**12 // QUANTITY[venue] * 10**6
        share = rng.randrange(700, 900) if poor and family == "total" else rng.randrange(970, 1001)
        rows.append(dict(market=market, family=family, prints=prints, linked=prints * share // 1000, reason=None))
    rows += [dict(market=f"kalshi:SYNTHETIC-ALT-{n}", family="spread", prints=None, linked=None, reason="alias")
             for n in range(3)]
    return sorted(rows, key=lambda r: r["market"])


def write_game(root, game, number, protocol):
    """All twenty runs of one invented game through the strategy's writer."""
    snap = snapshot(game, number)
    keys, legs = outcome_legs(snap, SHAPE)
    outcomes = Outcomes(keys, legs)
    start, end = (int(snap["config"][k]) for k in ("start_ns", "end_ns"))
    eligible = number % 31 != 29
    rows_of_market = coverage(Random(f"coverage:{game.event_id}"), snap, eligible,
                              game.block == "held_out" and number % 11 == 5)
    for direction in DIRECTIONS:
        story = STORIES[game.block, direction]
        quiet = number % 9 == 4 or (game.block, direction) == ("held_out", "make_pm") and number % 3 == 0
        offers = opportunities(Random(f"offers:{game.event_id}:{direction}"), story, eligible and not quiet)
        extra = Random(f"observed:{game.event_id}:{direction}")
        special = {("development", "make_k", 7): "held", ("held_out", "make_pm", 10): "unknown",
                   ("held_out", "make_k", 13): "held"}.get((game.block, direction, number))
        if special:  # The awkward game must fill at least once, on every path.
            offers = offers or opportunities(Random(f"special:{game.event_id}"), dict(story, orders=(2, 2)), True)
            offers[0].update(kind=special, luck=0, stale=False)
        against = story["drift"][1]
        for offer in offers:
            offer.update(waited=extra.randrange(-100, against + 1, 50), later=aftermath(extra, against // 2))
        for scenario, cell in product(SCENARIOS, CELLS):
            log = []
            for path in PATHS:
                actor = Actor(outcomes, list(outcomes.legs.values()), direction, scenario, cell, path, start)
                rng = Random(f"noise:{game.event_id}:{direction}:{path}")
                if (game.block, direction, number) == ("held_out", "make_k", 17):
                    breach(actor)
                elif eligible:
                    play(actor, offers, rng, Random(f"observed:{game.event_id}:{direction}:{path}"))
                actor.close(end, eligible)
                log += actor.log
            target = root / f"{number:03}" / direction / scenario / f"{cell[0] // MS}-{cell[1] // MS}"
            target.mkdir(parents=True)
            writer = MakerWriter(target, protocol_sha256=protocol, event_id=game.event_id, shape_id=SHAPE,
                                 direction=direction, scenario=scenario, maker_ns=cell[0], hedge_ns=cell[1])
            for t, path, mode, kind, body, _ in ordered(log):
                writer.row(t, 0, path, mode, kind, body)
            for row in rows_of_market:
                writer.row(end, 0, None, None, "coverage", row)
            writer.finish()
    return snap


def evidence(games, block):
    """Facts from outside the replay. A few held-out settlements stay unverified."""
    mine = sorted(e for e, g in games.items() if g.block == block)
    return dict(version=1, events=[
        dict(event_id=e, settlement_verified=block == "development" or n % 14 != 3, maker_scenario="on",
             maker_evidence_sha256=hashlib.sha256(b"synthetic").hexdigest()) for n, e in enumerate(mine)])


def write(out, development=31, held_out=42, *, results=None, evaluated=True):
    """Generate, evaluate and export. ``results`` keeps the raw strategy output."""
    games = roster(development, held_out)
    protocol = encoded(dict(thresholds_sha256=THRESHOLDS.sha256, split_sha256=THRESHOLDS.split_sha256,
                            note="synthetic protocol, not a frozen one"))
    lock = hashlib.sha256(protocol).hexdigest()
    out = Path(out).resolve()
    out.parent.mkdir(parents=True, exist_ok=True)
    keep = Path(results).resolve() if results else Path(tempfile.mkdtemp(prefix="synthetic-", dir=out.parent))
    try:
        report = Report(out, games, dict(
            kind="synthetic", label="Synthetic data",
            note="Invented games with made-up prices, for testing this site. Nothing here is a result."))
        verified = {}
        for number, (event_id, game) in enumerate(sorted(games.items()), 1):
            number = number if game.block == "development" else number - development
            root = keep / game.block
            snap = write_game(root, game, number, lock)
            event, runs = Event(event_id, snap), {}
            for direction, scenario, cell in product(DIRECTIONS, SCENARIOS, CELLS):
                runs[direction, scenario, cell] = read_run(
                    root / f"{number:03}" / direction / scenario / f"{cell[0] // MS}-{cell[1] // MS}", event, lock)
            report.add(event, runs)
            verified.setdefault(game.block, []).extend(run.result for run in runs.values())
        return report.finish([
            evaluate(verified[block], games, block, protocol=protocol, evidence=evidence(games, block),
                     locked_protocol=lock) for block in sorted(verified)] if evaluated else ())
    finally:
        if not results:
            shutil.rmtree(keep, ignore_errors=True)
