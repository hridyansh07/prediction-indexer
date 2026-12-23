"""Figures over what a run recorded beside its decisions: quote terms, later prices, order endings.

Everything is integer arithmetic. Prices are 10^-4 dollars and sizes 10^-6 contracts, so a
price times a size is 10^-10 dollars. Only the averages are rounded, to six places of a dollar.
"""

from collections import Counter

from replay.strategies.hedged_maker.evaluate import THRESHOLDS
from replay.strategies.hedged_maker.output import ENDINGS, FAMILIES, HORIZONS, SECOND

from .collect import dec, ratio

SIDES = ("maker", "hedge")
HOUR = 3600 * SECOND


def average(total, contracts):
    """Dollars per contract from a price-times-size sum, rounded half up to six places."""
    return None if not contracts else dec((2 * total * 100 + contracts) // (2 * contracts), 6)


class Observed:
    """One direction, fee scenario, latency cell and fill bound, added up over its games."""

    def __init__(self):
        self.edge = Counter()  # contracts, fills, missing, quoted, waiting, at_fill
        self.moves = {(s, h): dict(sums=Counter(), orders=set(), games=set(), missing=Counter())
                      for s in SIDES for h in HORIZONS}
        self.quoting = {f: dict(orders=0, filled_orders=0, rested=0, rested_ns=0, filled=0,
                                **{k: Counter() for k in (*ENDINGS, "quote_blocks", "hedge_blocks")})
                        for f in FAMILIES[:3]}

    def add(self, game, episodes, quoting, summaries):
        """``quoting`` and ``summaries`` are the path's verified rows by family."""
        for episode in episodes:
            for fill in episode["fills"]:
                self._fill(game, fill)
        for family, into in self.quoting.items():
            for name in ("orders", "filled_orders"):
                into[name] += summaries[family][name]
            for name, value in quoting[family].items():
                if type(value) is dict:
                    into[name].update(value)
                elif name != "family":
                    into[name] += value

    def _fill(self, game, fill):
        qty, h0 = fill["qty"], fill["hedge_ask"]
        if h0 is None:
            self.edge["missing"] += 1
        else:
            self.edge.update(fills=1, contracts=qty, quoted=qty * (10**4 - fill["price"] - fill["quoted_hedge"]),
                             waiting=qty * (fill["quoted_hedge"] - h0), at_fill=qty * (10**4 - fill["price"] - h0))
        for horizon, sides in moves(fill).items():
            for side, (move, reason) in zip(SIDES, sides, strict=True):
                row = self.moves[side, horizon]
                if move is None:
                    row["missing"][reason] += 1
                    continue
                row["sums"].update(fills=1, contracts=qty, total=qty * move)
                row["orders"].add((game, fill["order"]))
                row["games"].add(game)

    def body(self, path):
        t, edge = THRESHOLDS, self.edge
        least = t.active_pessimistic_games_min if path == "P" else t.active_neutral_games_min
        after = []
        for (side, horizon), row in self.moves.items():
            sums, orders, games = row["sums"], len(row["orders"]), len(row["games"])
            after.append(dict(
                side=side, after_s=dec(horizon, 9), fills=sums["fills"], orders=orders, games=games,
                contracts=dec(sums["contracts"], 6), total=dec(sums["total"], 10),
                average=average(sums["total"], sums["contracts"]), missing=sum(row["missing"].values()),
                missing_reasons=dict(sorted(row["missing"].items())),
                thin=orders < t.neutral_orders_min or games < least))
        whole = {name: sum((row[name] for row in self.quoting.values()), type(value)())
                 for name, value in self.quoting[FAMILIES[0]].items()}
        return dict(
            edge=dict(fills=edge["fills"], missing=edge["missing"], contracts=dec(edge["contracts"], 6), **{
                name: dict(total=dec(edge[name], 10), average=average(edge[name], edge["contracts"]))
                for name in ("quoted", "waiting", "at_fill")}),
            moves=after, quoting={f: quoting_row(row) for f, row in (*self.quoting.items(), ("event", whole))},
            quote_blocks=dict(sorted(whole["quote_blocks"].items())),
            hedge_blocks=dict(sorted(whole["hedge_blocks"].items())))


def moves(fill):
    """{horizon: ((move, reason) for the bought token, (move, reason) for the hedge)} in 10^-4 dollars.

    Below zero always means against us: our token's bid fell, or the hedge's ask rose.
    Without a move the reason says why: ``origin`` had no price at the fill, ``empty`` had
    nobody on that side later, the rest are the strategy's own.
    """
    out = {}
    for horizon, (bid, _, reason, _, ask, hedge_reason) in fill["marks"].items():
        out[horizon] = tuple(
            (None, reason) if reason != "ok" else (None, "origin") if start is None else
            (None, "empty") if now is None else (sign * (now - start), "ok")
            for start, now, reason, sign in ((fill["local_bid"], bid, reason, 1),
                                             (fill["hedge_ask"], ask, hedge_reason, -1)))
    return out


def quoting_row(row):
    """Posted orders of one market family: how long they waited, what filled and why they ended."""
    return dict(orders=row["orders"], filled_orders=row["filled_orders"], rested=row["rested"],
                rested_s=dec(row["rested_ns"], 9), per_hour=ratio(row["filled_orders"] * HOUR, row["rested_ns"]),
                endings=dict(filled=row["filled"], **{k: dict(sorted(row[k].items())) for k in ENDINGS}))
