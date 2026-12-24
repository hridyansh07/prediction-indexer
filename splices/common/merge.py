"""Which copy of an update reaches the tape when several sockets carry one feed.

Every socket on a merged lane has the same subscription, so each update arrives
once per socket. The first copy is written and the others are dropped. That is
safe only if a dropped frame really is a copy, so nothing here compares times or
guesses: a book update is a copy when the *venue* gave it a position the tape has
already passed, and an update without a position is a copy when its content is
identical.

The one rule that keeps holes off the tape: **a socket's changes count only while
that socket has followed the market without a break since its own snapshot.** Any
two sockets that satisfy it can take over from each other at any moment. A socket
that misses something stops counting for that market until it is given a new
snapshot, and when no socket is left the market's book is over and the tape says
so.

Pure bookkeeping, no I/O and no clock of its own, so it can be tested against
every interleaving.
"""

from __future__ import annotations

from collections import OrderedDict
from enum import Enum
from typing import Hashable, Iterable

__all__ = ["BookMerge", "Change", "Repeats"]

#: Where an update sits in one market's history: `(run, number, step)`.
#:
#: `run` counts the venue's numbering restarts, `number` is the venue's own, and
#: `step` separates updates that share a number.
Position = tuple[int, int, int]

#: The step of a snapshot where several changes may share a number. It holds all of
#: them, so it sorts last. Where a number is one change, a snapshot at that number
#: is the same book and the same position, and its step is 0 like the change's.
SNAPSHOT = 1 << 62

#: First number of a book the venue did not number. Kept far below zero so that
#: any numbered snapshot supersedes it and `number < 0` identifies it.
UNNUMBERED = -(1 << 62)


class Change(Enum):
    """What one change means for the tape."""

    #: Not on the tape yet. Write it.
    NEW = "new"
    #: Another socket's copy is on the tape.
    REPEAT = "repeat"
    #: This socket has no snapshot for the market yet, so the change has no book.
    EARLY = "early"
    #: This socket missed something before this change, and stopped counting.
    HOLE = "hole"


class BookMerge:
    """Positions of every market, per socket and on the tape.

    `dense` says whether the venue numbers one market's changes consecutively, so
    that a skipped number proves a loss. Polymarket's `seq` is dense. Kalshi's
    `clock` skips, and several changes may share one, so there the socket's own
    message sequence is what proves a loss and this only orders.
    """

    def __init__(self, sockets: int, *, dense: bool) -> None:
        if sockets < 1:
            raise ValueError("a lane needs at least one socket")
        self.dense = dense
        self.written: dict[str, Position] = {}
        #: Markets whose book ended since the caller last emptied this.
        self.ended: list[str] = []
        self._at: list[dict[str, Position]] = [{} for _ in range(sockets)]
        #: Set while a socket's snapshot was older than the tape: the position it
        #: must reach before it counts. A copy that is merely slow gets there in
        #: moments. One whose venue clock was reset never does, and must not be
        #: mistaken for cover.
        self._behind: list[dict[str, Position]] = [{} for _ in range(sockets)]
        self._runs: dict[str, list[Hashable]] = {}

    # -- questions ---------------------------------------------------------

    def follows(self, socket: int, market: str) -> bool:
        """Whether this socket alone could carry the market on from the tape."""
        own = self._at[socket].get(market)
        if own is None or market in self._behind[socket]:
            return False
        written = self.written[market]
        return own[0] == written[0] and (own[1] < 0) == (written[1] < 0)

    def covered(self, market: str, *, without: int | None = None) -> bool:
        return any(
            socket != without and self.follows(socket, market)
            for socket in range(len(self._at))
        )

    def at(self, socket: int, market: str) -> Position | None:
        return self._at[socket].get(market)

    # -- the two kinds of update -------------------------------------------

    def snapshot(
        self, socket: int, market: str, number: int | None, run: Hashable = None
    ) -> bool:
        """A whole book. Returns whether to write it.

        Written when the tape has no book, or when this one may hold something the
        tape does not. Where changes may share a number, that includes one at the
        number of the tape's last change: more of them may have followed it.
        """
        written = self.written.get(market)
        if number is None:
            if written is not None and self.covered(market, without=socket):
                # Another socket has a numbered or already-owned book. This one
                # cannot be placed against it, so it does not count.
                self._at[socket].pop(market, None)
                self._behind[socket].pop(market, None)
                return False
            before = written[1] if written is not None and written[1] < 0 else UNNUMBERED
            position = (0, before + 1, SNAPSHOT)
            self._runs.pop(market, None)
            self._at[socket][market] = self.written[market] = position
            self._behind[socket].pop(market, None)
            return True

        position = (self._run(market, run), number, 0 if self.dense else SNAPSHOT)
        self._at[socket][market] = position
        self._behind[socket].pop(market, None)
        if written is None or position > written:
            self.written[market] = position
            return True
        if position < written:
            self._behind[socket][market] = written
            if not self.dense and not self.covered(market):
                # Every socket's book is now older than the tape's. That may be the
                # venue counting from lower down again, and then later changes
                # belong to a book the tape does not have. Dense numbers restart
                # under a new run, so there it is only a late copy.
                self.forget((market,))
                self.ended.append(market)
        return False

    def change(
        self, socket: int, market: str, number: int | None, run: Hashable = None
    ) -> Change:
        """One change to a book this socket should already have."""
        own = self._at[socket].get(market)
        if own is None:
            return Change.EARLY
        written = self.written[market]

        if own[1] < 0:
            if number is None:
                position = (own[0], own[1] + 1, 0)
            else:
                # The venue started numbering a book it sent without a number.
                position = (self._run(market, run), number, 0)
                if written[1] < 0:
                    self._at[socket][market] = self.written[market] = position
                    return Change.NEW
                if position > (written[0], written[1] + (1 if self.dense else 0), SNAPSHOT):
                    return self._hole(socket, market)
        elif number is None:
            return self._hole(socket, market)
        else:
            position = (self._run(market, run), number, 0)
            if position[0] != own[0]:
                return self._hole(socket, market)
            if self.dense:
                if number <= own[1]:
                    return Change.REPEAT
                if number != own[1] + 1:
                    return self._hole(socket, market)
            elif number == own[1] and own[2] != SNAPSHOT:
                position = (own[0], number, own[2] + 1)
            elif number <= own[1] or self._jumped(socket, market, own[1], number):
                return self._hole(socket, market)

        self._at[socket][market] = position
        target = self._behind[socket].get(market)
        if target is not None and position >= target:
            del self._behind[socket][market]
        if position > written:
            self.written[market] = position
            return Change.NEW
        return Change.REPEAT

    # -- losing track ------------------------------------------------------

    def lose(self, socket: int, markets: Iterable[str] | None = None) -> None:
        """This socket no longer follows these markets (all of them by default)."""
        for market in list(self._at[socket] if markets is None else markets):
            if self._at[socket].pop(market, None) is None:
                continue
            self._behind[socket].pop(market, None)
            if not self.covered(market):
                self.forget((market,))
                self.ended.append(market)

    def forget(self, markets: Iterable[str]) -> None:
        """Drops everything about markets that are no longer wanted."""
        for market in markets:
            self.written.pop(market, None)
            self._runs.pop(market, None)
            for socket in range(len(self._at)):
                self._at[socket].pop(market, None)
                self._behind[socket].pop(market, None)

    def stalled(self, socket: int, marks: dict[str, Position]) -> list[str]:
        """Markets where this socket has not reached an earlier `written` copy.

        Compared by number alone. A snapshot sorts after the changes at its number,
        but a socket that has those changes is not behind it.
        """
        own = self._at[socket]
        return [
            market for market, mark in marks.items()
            if market in own and market in self.written and own[market][:2] < mark[:2]
        ]

    def _jumped(self, socket: int, market: str, before: int, after: int) -> bool:
        """Whether a socket went past the tape without ever being where it was.

        The tape's number belongs to a change that every socket is sent, so a slow
        one passes through it. One that does not is counting in another numbering.
        """
        marks = (self.written[market], self._behind[socket].get(market))
        return any(mark is not None and before < mark[1] < after for mark in marks)

    def _hole(self, socket: int, market: str) -> Change:
        self.lose(socket, (market,))
        return Change.HOLE

    def _run(self, market: str, run: Hashable) -> int:
        """Runs are numbered as they appear, because their names have no order."""
        if run is None:
            return 0
        runs = self._runs.setdefault(market, [])
        if run in runs:
            return runs.index(run)
        runs.append(run)
        return len(runs) - 1


class Repeats:
    """Tells copies apart for updates that carry no position, such as trades.

    Identical updates can be genuine: two equal trades in one millisecond. So it
    counts per socket, and the nth identical update is a copy only once some
    socket's nth is on the tape.
    """

    def __init__(self, sockets: int, *, seconds: float) -> None:
        self._sockets = sockets
        self._seconds = seconds
        #: key -> [first seen, copies written, seen per socket...]
        self._seen: OrderedDict[Hashable, list[float]] = OrderedDict()

    def first(self, socket: int, key: Hashable, now: float) -> bool:
        while self._seen:
            oldest = next(iter(self._seen.values()))
            if now - oldest[0] <= self._seconds:
                break
            self._seen.popitem(last=False)
        tally = self._seen.get(key)
        if tally is None:
            tally = self._seen[key] = [now, 0, *([0] * self._sockets)]
        tally[2 + socket] += 1
        if tally[2 + socket] <= tally[1]:
            return False
        tally[1] += 1
        return True
