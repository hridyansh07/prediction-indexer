"""Detached per-book views: one read and one walk per changed side per cut."""

from __future__ import annotations

from replay.economic_fills import Fill, walk
from replay.strategy_sdk import plain
from replay.streams.protocol import require

# The book side each retainable ladder is read from.
_LADDER_SIDES = {"ask": "ask", "bid": "bid", "kalshi_complement_ask": "bid",
                 "kalshi_complement_bid": "ask"}

_NO_LADDERS = {}
_NO_AGES = {}


_ANY = 2**256
_REBUILD = (-1, _ANY)  # no touched price can be proven irrelevant


class BookView:
    """Detached state of one book; never references decoder objects.

    A view is immutable, except that the runtime moves ``last_change`` in place
    while nothing else of the book changed and no ring or probe retains it.
    ``ladders`` holds, in fill mode only (spec §13), the full best-first ladder
    of each retained side or transform, from the read the view already made.
    """

    __slots__ = ("validity", "reason", "last_change", "bid_present", "ask_present",
                 "best_bid", "best_ask", "fills", "transformed", "levels", "crossed",
                 "ladders", "best_changes", "projection_unit", "pair_counts")

    def __init__(self, validity, reason, last_change, bid_present, ask_present,
                 best_bid, best_ask, fills, transformed, levels, ladders=_NO_LADDERS,
                 best_changes=_NO_AGES, projection_unit=None, pair_counts=None):
        self.validity, self.reason, self.last_change = validity, reason, last_change
        self.bid_present, self.ask_present = bid_present, ask_present
        self.best_bid, self.best_ask = best_bid, best_ask
        self.fills, self.transformed, self.levels = fills, transformed, levels
        self.ladders = ladders
        self.best_changes = best_changes
        self.projection_unit = projection_unit
        # Compact native bid/ask subtotals. Transforms keep their source's
        # pair count; VIEW's existing reservation covers these scalar slots.
        self.pair_counts = (pair_counts if pair_counts is not None else tuple(
            sum(len(f.taken) + len(f.consumed) for f in fills.get(side, {}).values())
            for side in ("bid", "ask")))
        # The book's own best bid strictly above its best ask.
        self.crossed = (best_bid is not None and best_ask is not None
                        and best_bid[0] > best_ask[0])

    def moved(self, last_change):
        """This view after a book update that changed nothing it holds."""
        view = object.__new__(BookView)
        view.validity, view.reason, view.last_change = self.validity, self.reason, last_change
        view.bid_present, view.ask_present = self.bid_present, self.ask_present
        view.best_bid, view.best_ask = self.best_bid, self.best_ask
        view.fills, view.transformed, view.levels = self.fills, self.transformed, self.levels
        view.ladders, view.best_changes = _NO_LADDERS, self.best_changes
        view.projection_unit, view.pair_counts = self.projection_unit, self.pair_counts
        view.crossed = self.crossed
        return view

    def present(self, side):
        return self.bid_present if side == "bid" else self.ask_present


def unavailable_view(time):
    """A book with no observed state (e.g. a time-shifted leg before history)."""
    return BookView("not_initialized", None, time, False, False, None, None,
                    {}, {}, 0)


def read_side(book, side, sizes_atoms):
    """One best-first read of a side and one walk for every size.

    ``Book.levels(side, n)`` bounds only the returned tuple; its selection is a
    Python-level heap that measured slower than the C sort of a full read on
    deep books, so the side is read in full exactly once.
    """
    levels = book.levels(side)
    return levels, walk(levels, sizes_atoms)


def read_reach(book, side, sizes_atoms):
    """``read_side`` when nothing past the largest walk is kept: same fills, best and presence."""
    levels = book.reach(side, sizes_atoms[-1])
    return levels, walk(levels, sizes_atoms)


def _same(old, new):
    return (old.cost == new.cost and old.filled_atoms == new.filled_atoms
            and old.depth_limited == new.depth_limited and old.consumed == new.consumed
            and old.taken == new.taken)


def complement_ladder(levels, unit):
    """Project a best-first side to the opposite orientation's other side at ``unit - p``.

    Best-first bids become best-first asks and best-first asks best-first bids.
    """
    return tuple((unit - price, quantity) for price, quantity in levels)


def complement_ask(fill, unit):
    """Project a fill to the opposite orientation's other side at ``unit - p``.

    A bid fill becomes an ask fill and an ask fill a bid fill; ``cost`` maps to
    ``unit * filled - cost`` either way.
    """
    return Fill(fill.filled_atoms, unit * fill.filled_atoms - fill.cost, fill.depth_limited,
                tuple((unit - price, quantity) for price, quantity in fill.taken),
                tuple((unit - price, quantity) for price, quantity in fill.consumed))


def quiet_range(fills):
    """``ViewBuilder.quiet`` from the worst price the largest fill of each side consumed.

    The same rule as ``beyond``; a side the requirement does not read is always quiet.
    """
    limits = [_ANY, -1]
    for side, by_size in fills.items():
        largest = by_size[next(reversed(by_size))] if by_size else None
        known = largest is not None and not largest.depth_limited and largest.consumed
        limits[side == "ask"] = largest.consumed[-1][0] if known else (_ANY if side == "ask" else -1)
    return tuple(limits)


class LadderMirror:
    """The retained ladder sides of one book as of the last processed cut.

    Full ladders are needed only when a fill is priced, which is rare, but
    pricing can concern the state *before* the cut in hand (a staged commit or a
    scope boundary), and the decoder has already changed its book in place by
    then. So the levels are mirrored, one dict write per operation, and sorted
    into ladders only on demand.
    """

    __slots__ = ("sources", "native", "unit", "sides", "ladders", "charged")

    def __init__(self, builder):
        self.sources, self.native, self.unit = builder.ladders, builder.ladder_sides, builder.unit
        self.sides = {side: {} for side in self.native}
        self.ladders, self.charged = None, 0

    def update(self, book, operations):
        """Follow one cut: its operation lists, or ``None`` to read the whole book."""
        self.ladders = None
        if operations is None:
            for side in self.native:
                self.sides[side] = dict(book.levels(side))
            return
        for batch in operations:
            for operation in batch:
                levels = self.sides.get(operation["side"])
                if levels is not None:
                    price = int(operation["price"]["atoms"])
                    quantity = book.quantity(operation["side"], price)
                    if quantity:
                        levels[price] = quantity
                    else:
                        levels.pop(price, None)

    def read(self):
        """``{side or transform: best-first ladder}``, as an eager view retains it."""
        if self.ladders is None:
            ladders = {side: tuple(sorted(levels.items(), reverse=side == "bid"))
                       for side, levels in self.sides.items()}
            for source in self.sources:
                if source not in ladders:
                    ladders[source] = complement_ladder(ladders[_LADDER_SIDES[source]], self.unit)
            self.ladders = ladders
        return self.ladders

    def shape(self):
        """``(ladders, pairs)`` an eager view would retain, for the unchanged state charge."""
        ladders, pairs = 0, 0
        for levels in self.sides.values():
            ladders, pairs = ladders + 1, pairs + len(levels)
        for source in self.sources:
            if source not in self.sides:
                ladders, pairs = ladders + 1, pairs + len(self.sides[_LADDER_SIDES[source]])
        return ladders, pairs


class ViewBuilder:
    """Builds views for one book key from its static union requirement."""

    __slots__ = ("quiet", "sides", "sizes", "sizes_atoms", "transforms", "unit", "ladders",
                 "ladder_sides", "ages", "detached")

    def __init__(self, requirement, plan, *, ages=False, detached=False):
        quantity_unit = 10 ** int(plan["quantity_scale"])
        self.sides = requirement.sides
        self.sizes = requirement.sizes_contracts
        # ``(below, above)``: an operation on a bid strictly below ``below``, or on an
        # ask strictly above ``above``, cannot change the last view built here.
        self.quiet = _REBUILD
        self.sizes_atoms = tuple(size * quantity_unit for size in self.sizes)
        self.transforms = requirement.transforms
        self.unit = 10 ** int(plan["price_scale"])
        self.ladders = requirement.ladders
        self.ages = ages
        self.detached = detached  # the owner keeps a LadderMirror; views carry no ladder
        # Retained ladders depend on every level of their source side, even
        # when a deep touch leaves all fixed-size fills unchanged.
        self.ladder_sides = frozenset(_LADDER_SIDES[source] for source in self.ladders)
        require(type(self.ladders) is tuple and len(set(self.ladders)) == len(self.ladders)
                and all(source in _LADDER_SIDES for source in self.ladders)
                and all(source in self.sides or source in self.transforms for source in self.ladders)
                and self.ladder_sides <= set(self.sides), "retained ladder requirement")

    def build(self, book, last_change, prior=None, sides=None):
        """Detached view; with ``prior`` and ``sides``, untouched sides are reused.

        ``sides`` names the sides a cut's operations touched on a book that was
        and stays usable, so every other side's fills are provably unchanged.
        """
        reuse = (prior is not None and sides is not None and book.validity == "usable"
                 and prior.validity == "usable")
        ladder_sides = () if self.detached else self.ladder_sides
        ladders = () if self.detached else self.ladders
        if reuse and not ladders:
            return self._rebuild(book, last_change, prior, sides)
        self.quiet = _REBUILD
        fills, presence, best, levels = {}, {}, {}, 0
        pair_counts = [0, 0]
        retained = {} if ladders else _NO_LADDERS
        for side in self.sides:
            if reuse and (side not in sides or beyond(prior.fills[side], side, sides[side])):
                fills[side] = prior.fills[side]
                presence[side] = prior.present(side)
                best[side] = prior.best_bid if side == "bid" else prior.best_ask
                if side in ladder_sides:
                    old = prior.ladders[side]
                    # Refresh full depth independently of the fixed fills.
                    # Equal ladders keep their identity for epochs and retries.
                    side_levels = book.levels(side) if side in sides else old
                    retained[side] = old if old == side_levels else side_levels
                pair_counts[side == "ask"] = prior.pair_counts[side == "ask"]
            else:
                side_levels, side_fills = (
                    read_side if side in ladder_sides or not hasattr(book, "reach")
                    else read_reach)(book, side, self.sizes_atoms)
                if side in ladder_sides:
                    old = prior.ladders.get(side) if prior is not None else None
                    # Keep the prior object for an equal ladder (identity checks downstream).
                    retained[side] = old if old == side_levels else side_levels
                previous = prior.fills.get(side) if prior is not None else None
                if previous:
                    # Keep the prior object for an equal fill so downstream
                    # input fingerprints compare by identity.
                    side_fills = [old if _same(old, new) else new
                                  for old, new in zip(previous.values(), side_fills)]
                fills[side] = dict(zip(self.sizes, side_fills))
                presence[side] = bool(side_levels)
                best[side] = side_levels[0] if side_levels else None
                if prior is not None:
                    # Keep the prior object for an equal best quote (identity fingerprints).
                    old = prior.best_bid if side == "bid" else prior.best_ask
                    if old == best[side]:
                        best[side] = old
                pair_counts[side == "ask"] = sum(
                    len(f.taken) + len(f.consumed) for f in fills[side].values())
            levels += pair_counts[side == "ask"]
        transformed = {}
        if "kalshi_complement_ask" in self.transforms:
            transformed["kalshi_complement_ask"] = self._project(
                fills["bid"], prior, "bid", "kalshi_complement_ask")
            # Preserve A1's doubling of the *entire* native subtotal, not just bids.
            levels *= 2
        if "kalshi_complement_bid" in self.transforms:
            transformed["kalshi_complement_bid"] = self._project(
                fills["ask"], prior, "ask", "kalshi_complement_bid")
            levels += pair_counts[1]
        for transform, side in (("kalshi_complement_ask", "bid"), ("kalshi_complement_bid", "ask")):
            if transform in ladders:
                # Reused while its source ladder is the identical object.
                previous = prior.ladders.get(transform) if prior is not None else None
                retained[transform] = (
                    previous if previous is not None and prior.projection_unit == self.unit
                    and prior.ladders[side] is retained[side]
                    else complement_ladder(retained[side], self.unit))
        for ladder in retained.values():
            levels += len(ladder)
        best_changes = {
            source: (prior.best_changes[source] if prior is not None
                     and prior.ladders[source][:1] == retained[source][:1]
                     else last_change if book.validity != "not_initialized" else None)
            for source in ladders} if self.ages else _NO_AGES
        view = BookView(book.validity, plain(book.reason), last_change,
                        presence.get("bid", False), presence.get("ask", False),
                        best.get("bid"), best.get("ask"), fills, transformed, levels, retained,
                        best_changes, self.unit, tuple(pair_counts))
        if book.validity == "usable" and not ladders:
            self.quiet = quiet_range(fills)
        return view

    def _rebuild(self, book, last_change, prior, sides):
        """``build`` for operations on a usable book without attached ladders.

        Only the sides an operation could change are read again. When every fill
        and best quote comes back equal the view is the prior one, moved in time.
        """
        view = prior.moved(last_change)
        fills = None
        for side in self.sides:
            if side not in sides:
                continue
            before = prior.fills[side]
            if beyond(before, side, sides[side]):
                continue
            levels, walked = (read_reach if hasattr(book, "reach") else read_side)(
                book, side, self.sizes_atoms)
            after, same = {}, True
            for (size, old), new in zip(before.items(), walked):
                if _same(old, new):
                    after[size] = old  # keep the object: inputs compare by identity
                else:
                    after[size], same = new, False
            bid = side == "bid"
            best, old = levels[0] if levels else None, view.best_bid if bid else view.best_ask
            if same and best == old:
                continue
            if fills is None:
                fills = dict(prior.fills)
            if not same:
                fills[side] = after
                count = sum([len(f.taken) + len(f.consumed) for f in after.values()])
                view.pair_counts = (count, view.pair_counts[1]) if bid else (view.pair_counts[0], count)
            if best != old:
                if bid:
                    view.best_bid, view.bid_present = best, best is not None
                else:
                    view.best_ask, view.ask_present = best, best is not None
        if fills is None:
            return view
        view.fills = fills
        bid, ask = view.best_bid, view.best_ask
        view.crossed = bid is not None and ask is not None and bid[0] > ask[0]
        self.quiet = quiet_range(fills)
        levels = sum(view.pair_counts)
        if self.transforms:
            view.transformed = transformed = {}
            if "kalshi_complement_ask" in self.transforms:
                transformed["kalshi_complement_ask"] = self._project(
                    fills["bid"], prior, "bid", "kalshi_complement_ask")
                levels *= 2
            if "kalshi_complement_bid" in self.transforms:
                transformed["kalshi_complement_bid"] = self._project(
                    fills["ask"], prior, "ask", "kalshi_complement_bid")
                levels += view.pair_counts[1]
        view.levels = levels
        return view

    def _project(self, fills, prior, side, transform):
        previous = (prior.transformed.get(transform) if prior is not None
                    and prior.projection_unit == self.unit else None)
        native = prior.fills.get(side) if previous else None
        if native and all(fill is native.get(size) for size, fill in fills.items()):
            return previous
        projected = {}
        for size, fill in fills.items():
            if native and fill is native.get(size):
                old = previous[size]
                # Reuse the projection, but preserve A1's fresh Fill identity
                # on partial rebuilds: selection and ring charges depend on it.
                projected[size] = Fill(old.filled_atoms, old.cost, old.depth_limited,
                                       old.taken, old.consumed)
            else:
                projected[size] = complement_ask(fill, self.unit)
        return projected


def quote_ages(sources, views, time):
    """Ages of each walked ladder's own committed best-level change."""
    rows = []
    for source, view in zip(sources, views):
        best = view.best_changes[source]
        book = None if view.validity == "not_initialized" else time - view.last_change
        require(book is None or book >= 0, "quote age before book update")
        require(best is None or time >= best, "quote age before best update")
        rows.append({"book_ns": None if book is None else str(book),
                     "best_ns": None if best is None else str(time - best)})
    return rows


def touched_sides(cut):
    """Per changed key: ``None`` (rebuild every side) or ``{side: extreme price}``.

    Operations name their side and price. The extreme is the best touched
    price (highest bid, lowest ask): a side whose touched prices are all
    strictly worse than everything its fills consumed is provably unchanged.
    """
    result = {}
    for transition in cut.body["book_transitions"]:
        key = transition["key"]
        key = (key["instrument"], key["orientation"])
        decision = transition["decision"]
        if decision["kind"] != "operations" or result.get(key, ()) is None:
            result[key] = None
            continue
        operations = decision["operations"]
        if len(operations) == 1 and key not in result:
            operation = operations[0]
            result[key] = {operation["side"]: int(operation["price"]["atoms"])}
            continue
        sides = result.setdefault(key, {})
        for operation in operations:
            side, price = operation["side"], int(operation["price"]["atoms"])
            prior = sides.get(side)
            if prior is None or (price > prior if side == "bid" else price < prior):
                sides[side] = price
    return result


def beyond(fills, side, price):
    """True when ``price`` is strictly worse than every level ``fills`` consumed."""
    if not fills:
        return False
    largest = fills[next(reversed(fills))]
    if largest.depth_limited or not largest.consumed:
        return False
    last = largest.consumed[-1][0]
    return price > last if side == "ask" else price < last
