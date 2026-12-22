"""Exact claim routes between one Kalshi and one Polymarket market (HEDGED_MAKER_V1 §1).

A route needs the same binary partition of the same full-game space on both
venues. Matching compares effective claim IDs, never labels, lines or names.
"""

from dataclasses import dataclass

from analysis.claims import claim_id
from replay.economic_sdk.outcomes import outcome_scope

FAMILIES = ("moneyline_2way", "point_spread", "total_points")
VENUES = {"kalshi": "2", "polymarket": "6"}  # native quantity scale


@dataclass(frozen=True, slots=True)
class Binary:
    """One market's two books, reference book first (Kalshi YES, least PM key)."""

    venue: str
    market: str
    books: tuple[tuple[str, str], tuple[str, str]]
    claims: tuple[str, str]  # effective IDs after negation, aligned with books
    keys: tuple[frozenset[str], frozenset[str]]


@dataclass(frozen=True, slots=True)
class Match:
    """One claim partition listed on both venues, with the market chosen on each."""

    event: str
    family: str
    shape: str
    kalshi: Binary
    polymarket: Binary
    aliases: tuple[str, ...]  # other markets on the same claims; counted, never pooled

    @property
    def group(self):
        return self.event, self.family, self.shape, tuple(sorted(self.kalshi.claims))


@dataclass(frozen=True, slots=True)
class Route:
    """BUY ``book`` passively, then BUY ``hedge_book``. Together they pay one."""

    direction: str  # make_pm or make_k
    event: str
    family: str
    shape: str
    market: str
    book: tuple[str, str]
    claim: str
    hedge_market: str
    hedge_book: tuple[str, str]
    hedge_claim: str


@dataclass(frozen=True, slots=True)
class Routes:
    matches: tuple[Match, ...]
    routes: tuple[Route, ...]  # by direction, then family, market and book
    excluded: tuple[tuple[str, str], ...]  # sorted (market ID, reason)

    def get(self, direction, book):
        return next((r for r in self.routes if r.direction == direction and r.book == book), None)


def _binary(view, member, plans, types):
    """Return the market's Binary, or the reason it has none."""
    market = member["market_id"]
    venue = market.partition(":")[0]
    if venue not in VENUES:
        return "venue"
    if types.get(market) not in FAMILIES:
        return "family"
    books = tuple(sorted((b["instrument"], b["orientation"]) for b in member["books"]))
    if len(books) != 2 or books[0] == books[1]:
        return "books"
    if venue == "kalshi":
        books = books[::-1]  # outcome before complement
        if books[0][0] != books[1][0] or [b[1] for b in books] != ["outcome", "complement"]:
            return "books"
    elif books[0][0] == books[1][0]:
        return "books"
    for book in books:
        plan = plans.get(book)
        if plan is None or plan["venue"] != venue or plan["lane"] != venue:
            return "plan"
        if plan["price_scale"] != "4" or plan["quantity_scale"] != VENUES[venue]:
            return "scale"
    legs = [view.leg(book) for book in books]
    if None in legs:
        return view.status(books[legs.index(None)])[0]
    space = view.spaces[legs[0].shape_id]
    if space.scope != "full_game":
        return "scope"
    if any(leg.market_id != market for leg in legs) or not view.is_partition(books):
        return "partition"
    if not all(leg.keys for leg in legs):
        return "partition"  # a tautology and its empty complement are not a bet
    return Binary(venue, market, books, tuple(claim_id(leg.keys, leg.shape_id) for leg in legs),
                  tuple(leg.keys for leg in legs))


def _routes(match):
    for direction, maker, hedge in (("make_pm", match.polymarket, match.kalshi),
                                    ("make_k", match.kalshi, match.polymarket)):
        for i, book in enumerate(maker.books):
            same = hedge.claims.index(maker.claims[i])
            if hedge.keys[same] != maker.keys[i] or hedge.keys[1 - same] != maker.keys[1 - i]:
                raise ValueError("equal claim IDs with different outcome keys")
            yield Route(direction, match.event, match.family, match.shape, maker.market, book,
                        maker.claims[i], hedge.market, hedge.books[1 - same], hedge.claims[1 - same])


def build_routes(snapshot, scope_index, previous=()):
    """Derive every route of one scope.

    ``previous`` holds the matches in force before this scope. One is kept while
    both its markets are unchanged; otherwise the least market ID per venue wins.
    """
    view = outcome_scope(snapshot, scope_index)
    members = sorted(snapshot["scopes"][scope_index]["members"], key=lambda m: m["market_id"])
    if not view.available:
        return Routes((), (), tuple((m["market_id"], view.unavailable) for m in members))
    document = snapshot["outcomes"]["document"]
    types = {m["market_id"]: m["market_type"] for m in document["markets"]}
    plans = {(p["instrument"], p["orientation"]): p for p in snapshot["plans"]}
    kept = {match.group: match for match in previous}
    groups, excluded = {}, []
    for member in members:
        found = _binary(view, member, plans, types)
        if type(found) is str:
            excluded.append((member["market_id"], found))
            continue
        group = (document["event_id"], types[found.market], view.leg(found.books[0]).shape_id,
                 tuple(sorted(found.claims)))
        groups.setdefault(group, {}).setdefault(found.venue, []).append(found)
    matches = []
    for group, venues in sorted(groups.items()):
        if len(venues) != len(VENUES):
            excluded += [(m.market, "unmatched") for ms in venues.values() for m in ms]
            continue
        chosen = venues["kalshi"][0], venues["polymarket"][0]  # members arrive in ID order
        old = kept.get(group)
        if old and old.kalshi in venues["kalshi"] and old.polymarket in venues["polymarket"]:
            chosen = old.kalshi, old.polymarket
        aliases = tuple(m.market for ms in venues.values() for m in ms if m not in chosen)
        excluded += [(market, "alias") for market in aliases]
        matches.append(Match(*group[:3], *chosen, tuple(sorted(aliases))))
    routes = sorted((r for m in matches for r in _routes(m)),
                    key=lambda r: (r.direction, r.family, r.market, r.book))
    return Routes(tuple(matches), tuple(routes), tuple(sorted(excluded)))
