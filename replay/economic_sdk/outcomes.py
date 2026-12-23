"""Immutable normal-resolution outcome views, used during basket construction."""

from collections import OrderedDict
from dataclasses import dataclass
from threading import RLock
from types import MappingProxyType


@dataclass(frozen=True)
class Space:
    shape_id: str
    scope: str
    coverage: str
    best_of: int | None
    keys: tuple[str, ...]


@dataclass(frozen=True)
class Leg:
    book: tuple[str, str]
    market_id: str
    shape_id: str
    claim_id: str
    negated: bool
    keys: frozenset[str]


_COVERS = {}   # question -> complete sets; scopes of one event mostly offer the same books


class OutcomeScope:
    """Set algebra only. Exhaustive coverage is required for partitions."""

    def __init__(self, snapshot, scope_index):
        scope = snapshot["scopes"][scope_index]
        recorded = snapshot.get("outcomes") if snapshot["version"] in (2, 3) else None
        self.available = bool(recorded and recorded["provider"] == "universe")
        self.unavailable = None if self.available else "outcomes_unavailable"
        spaces, legs, statuses = {}, {}, {}
        if self.available:
            doc = recorded["document"]
            spaces = {
                s["space_shape_id"]: Space(
                    s["space_shape_id"],
                    s["scope"],
                    s["coverage"],
                    s["best_of"],
                    tuple(s["outcome_keys"]),
                )
                for s in doc["spaces"]
            }
            claims = {c["claim_id"]: c for c in doc["claims"]}
            for row in scope["outcome_books"]:
                book = row["instrument"], row["orientation"]
                statuses[book] = row["status"], row["reason"]
                if row["status"] == "MASKED":
                    keys = frozenset(claims[row["claim_id"]]["outcome_keys"])
                    if row["negated"]:
                        keys = frozenset(spaces[row["space_shape_id"]].keys) - keys
                    legs[book] = Leg(
                        book,
                        row["market_id"],
                        row["space_shape_id"],
                        row["claim_id"],
                        row["negated"],
                        keys,
                    )
        else:
            statuses = {
                (b["instrument"], b["orientation"]): ("OUTCOMES_UNAVAILABLE", None)
                for m in scope["members"]
                for b in m["books"]
            }
        self.spaces = MappingProxyType(spaces)
        self._legs, self._statuses = MappingProxyType(legs), MappingProxyType(statuses)

    def leg(self, book_key):
        return self._legs.get(book_key)

    def status(self, book_key):
        return self._statuses.get(book_key, ("NOT_IN_MODEL", None))

    def payoff(self, book_keys):
        legs = [self.leg(k) for k in book_keys]
        if not legs:
            return {}
        if any(leg is None for leg in legs):
            raise ValueError("payoff requires MASKED legs")
        shapes = {leg.shape_id for leg in legs}
        if len(shapes) != 1:
            raise ValueError("payoff requires one outcome space")
        shape = next(iter(shapes))
        return {
            shape: tuple(
                sum(key in leg.keys for leg in legs) for key in self.spaces[shape].keys
            )
        }

    def is_partition(self, book_keys):
        legs = [self.leg(k) for k in book_keys]
        if not legs or any(leg is None for leg in legs):
            return False
        shape = legs[0].shape_id
        if (
            any(leg.shape_id != shape for leg in legs)
            or self.spaces[shape].coverage != "EXHAUSTIVE"
        ):
            return False
        union = set()
        for leg in legs:
            if union & leg.keys:
                return False
            union.update(leg.keys)
        return union == set(self.spaces[shape].keys)

    def implications(self, book_keys):
        legs = [self._legs[k] for k in sorted(set(book_keys)) if k in self._legs]
        return [
            (a.book, b.book)
            for a in legs
            for b in legs
            if a.shape_id == b.shape_id and a.keys < b.keys
        ]

    def complete_sets(self, book_keys, *, max_legs=4, limit=4096):
        if type(max_legs) is not int or max_legs < 1 or type(limit) is not int or limit < 0:
            raise ValueError("invalid complete-set bounds")
        # Every exact cover holds exactly one leg with any given outcome, so branching on one
        # uncovered outcome finds each cover once, whichever outcome is chosen; the last leg is a lookup.
        by_shape = {}
        for book in sorted(set(book_keys)):
            leg = self.leg(book)
            if leg is not None and self.spaces[leg.shape_id].coverage == "EXHAUSTIVE":
                by_shape.setdefault(leg.shape_id, []).append(leg)
        asked = (max_legs, limit, tuple((shape, self.spaces[shape].keys, tuple((leg.book, leg.keys) for leg in legs))
                                        for shape, legs in sorted(by_shape.items())))
        if asked in _COVERS:   # scopes of one event mostly offer the same books
            return list(_COVERS[asked])
        result = []
        for shape, legs in sorted(by_shape.items()):
            keys = self.spaces[shape].keys
            counts = {key: 0 for key in keys}
            for leg in legs:
                for key in leg.keys:
                    if key in counts:
                        counts[key] += 1
            # Rarest outcome = lowest bit, so the next outcome to cover is one integer operation away.
            bit = {key: 1 << i for i, key in enumerate(sorted(counts, key=lambda k: (counts[k], k)))}
            full, exact, cover = (1 << len(bit)) - 1, {}, {b: [] for b in bit.values()}
            for leg in legs:
                if not leg.keys <= counts.keys():
                    continue   # never a subset of what remains; the old search skipped it too
                mask = sum(bit[key] for key in leg.keys)
                exact.setdefault(mask, []).append(leg.book)
                for key in leg.keys:
                    cover[bit[key]].append((mask, leg.book))

            def search(remaining, chosen, left):
                if left == 1 or remaining == 0:
                    found = exact.get(remaining, ()) if remaining else ((),)
                    for book in found:
                        result.append(tuple(sorted(chosen + (book,) if remaining else chosen)))
                        if len(result) > limit:
                            raise ValueError("complete-set limit exceeded")
                    return
                for mask, book in cover[remaining & -remaining]:
                    if mask & remaining == mask:
                        search(remaining ^ mask, chosen + (book,), left - 1)

            search(full, (), max_legs)
        result.sort()
        if len(_COVERS) >= 64:
            _COVERS.clear()
        _COVERS[asked] = tuple(result)
        return result


# Identity keys avoid hashing a snapshot's nested JSON. Strong owners prevent id
# reuse, and the LRU retains at most eight recently requested scope views.
_CACHE = OrderedDict()
_CACHE_LOCK = RLock()


def outcome_scope(snapshot, scope_index):
    if type(scope_index) is not int or not 0 <= scope_index < len(snapshot["scopes"]):
        raise IndexError("outcome scope index")
    cache_key = id(snapshot), scope_index
    with _CACHE_LOCK:
        if cache_key in _CACHE:
            owner, view = _CACHE.pop(cache_key)
        else:
            owner, view = snapshot, OutcomeScope(snapshot, scope_index)
        _CACHE[cache_key] = owner, view
        while len(_CACHE) > 8:
            _CACHE.popitem(last=False)
        return view
