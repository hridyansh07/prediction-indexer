"""The rules that decide which copy of an update reaches the tape."""

from __future__ import annotations

import random
import unittest

from splices.common.merge import BookMerge, Change, Repeats


class DensePositionTests(unittest.TestCase):
    """Polymarket: `seq` is dense per asset, and `epoch` names a publisher run."""

    def setUp(self) -> None:
        self.merge = BookMerge(2, dense=True)

    def test_each_update_is_written_once_whichever_socket_is_first(self) -> None:
        merge = self.merge
        self.assertTrue(merge.snapshot(0, "a", 5, "e"))
        self.assertFalse(merge.snapshot(1, "a", 5, "e"))
        self.assertIs(merge.change(1, "a", 6, "e"), Change.NEW)
        self.assertIs(merge.change(0, "a", 6, "e"), Change.REPEAT)
        self.assertIs(merge.change(0, "a", 7, "e"), Change.NEW)
        self.assertIs(merge.change(1, "a", 7, "e"), Change.REPEAT)

    def test_a_change_before_this_sockets_own_book_is_not_used(self) -> None:
        self.merge.snapshot(0, "a", 5, "e")
        self.assertIs(self.merge.change(1, "a", 6, "e"), Change.EARLY)
        self.assertIs(self.merge.change(0, "a", 6, "e"), Change.NEW)

    def test_a_missed_number_stops_that_socket_and_not_the_book(self) -> None:
        merge = self.merge
        merge.snapshot(0, "a", 5, "e")
        merge.snapshot(1, "a", 5, "e")
        self.assertIs(merge.change(0, "a", 7, "e"), Change.HOLE)
        self.assertEqual(merge.ended, [])
        self.assertIs(merge.change(1, "a", 6, "e"), Change.NEW)
        self.assertIs(merge.change(1, "a", 7, "e"), Change.NEW)
        self.assertIs(merge.change(0, "a", 8, "e"), Change.EARLY)

    def test_the_book_ends_when_the_last_socket_misses_something(self) -> None:
        merge = self.merge
        merge.snapshot(0, "a", 5, "e")
        self.assertIs(merge.change(0, "a", 7, "e"), Change.HOLE)
        self.assertEqual(merge.ended, ["a"])
        self.assertTrue(merge.snapshot(1, "a", 7, "e"), "the next book starts a new one")

    def test_losing_one_socket_leaves_its_markets_to_the_other(self) -> None:
        merge = self.merge
        for market in "ab":
            merge.snapshot(0, market, 1, "e")
        merge.snapshot(1, "a", 1, "e")
        merge.lose(0)
        self.assertEqual(merge.ended, ["b"])

    def test_a_snapshot_behind_the_tape_counts_only_once_it_has_caught_up(self) -> None:
        merge = self.merge
        merge.snapshot(0, "a", 5, "e")
        for number in (6, 7):
            merge.change(0, "a", number, "e")
        self.assertFalse(merge.snapshot(1, "a", 5, "e"))
        self.assertFalse(merge.follows(1, "a"))
        self.assertIs(merge.change(1, "a", 6, "e"), Change.REPEAT)
        self.assertFalse(merge.follows(1, "a"))
        self.assertIs(merge.change(1, "a", 7, "e"), Change.REPEAT)
        self.assertTrue(merge.follows(1, "a"))

    def test_a_publisher_restart_needs_a_new_book(self) -> None:
        """Numbers start again, so a low one is newer than the high one before it."""
        merge = self.merge
        merge.snapshot(0, "a", 900, "old")
        merge.snapshot(1, "a", 900, "old")
        self.assertIs(merge.change(0, "a", 1, "new"), Change.HOLE)
        self.assertTrue(merge.snapshot(0, "a", 1, "new"))
        self.assertIs(merge.change(0, "a", 2, "new"), Change.NEW)
        self.assertIs(merge.change(1, "a", 901, "old"), Change.REPEAT, "the old run is over")
        self.assertFalse(merge.follows(1, "a"))

    def test_an_unnumbered_book_is_followed_from_one_socket(self) -> None:
        merge = self.merge
        self.assertTrue(merge.snapshot(0, "a", None))
        self.assertFalse(merge.snapshot(1, "a", None), "it cannot be placed against the first")
        self.assertIs(merge.change(0, "a", None), Change.NEW)
        self.assertIs(merge.change(1, "a", None), Change.EARLY)
        self.assertIs(merge.change(0, "a", 12, "e"), Change.NEW, "numbering begins")
        self.assertIs(merge.change(0, "a", 14, "e"), Change.HOLE)

    def test_a_market_that_stopped_on_one_socket_is_named(self) -> None:
        merge = self.merge
        merge.snapshot(0, "a", 5, "e")
        merge.snapshot(1, "a", 5, "e")
        merge.change(0, "a", 6, "e")
        marks = dict(merge.written)
        self.assertEqual(merge.stalled(1, marks), ["a"])
        self.assertEqual(merge.stalled(0, marks), [])

    def test_a_book_at_the_number_already_written_is_a_copy(self) -> None:
        """One number is one change, so the two are the same book. A socket that
        only had the change is as far along as one that was sent the book."""
        merge = self.merge
        merge.snapshot(0, "a", 5, "e")
        merge.change(0, "a", 6, "e")
        self.assertFalse(merge.snapshot(1, "a", 6, "e"))
        self.assertEqual(merge.at(0, "a"), merge.at(1, "a"))
        self.assertEqual(merge.stalled(0, dict(merge.written)), [])

    def test_an_older_book_on_every_socket_does_not_rewind_the_tape(self) -> None:
        """A restart shows in the epoch, so a lower number is only a late copy."""
        merge = self.merge
        merge.snapshot(0, "a", 5, "e")
        merge.change(0, "a", 6, "e")
        self.assertFalse(merge.snapshot(0, "a", 5, "e"))
        self.assertEqual(merge.ended, [])
        self.assertIs(merge.change(0, "a", 6, "e"), Change.REPEAT)
        self.assertIs(merge.change(0, "a", 7, "e"), Change.NEW)


class SharedNumberTests(unittest.TestCase):
    """Kalshi: `clock` skips values, and several deltas may share one."""

    def setUp(self) -> None:
        self.merge = BookMerge(2, dense=False)

    def test_deltas_at_one_clock_are_matched_by_their_place_in_it(self) -> None:
        merge = self.merge
        for socket in (0, 1):
            merge.snapshot(socket, "a", 10)
        self.assertEqual([merge.change(0, "a", 14) for _ in range(3)], [Change.NEW] * 3)
        self.assertEqual([merge.change(1, "a", 14) for _ in range(3)], [Change.REPEAT] * 3)
        self.assertIs(merge.change(1, "a", 14), Change.NEW)

    def test_a_snapshot_at_a_clock_only_partly_written_is_written(self) -> None:
        """It may hold deltas of that clock the tape does not have. Dropping it
        loses them for good if the socket that was part-way through goes away."""
        merge = self.merge
        merge.snapshot(0, "a", 10)
        merge.change(0, "a", 14)
        self.assertTrue(merge.snapshot(1, "a", 14))
        self.assertIs(merge.change(0, "a", 14), Change.REPEAT, "the snapshot holds it")
        self.assertFalse(merge.snapshot(0, "a", 14))

    def test_a_socket_level_with_the_clock_has_not_stopped(self) -> None:
        """The other socket's snapshot sorts after this one's last delta, and in a
        quiet market nothing would ever move this one past it."""
        merge = self.merge
        merge.snapshot(0, "a", 10)
        merge.change(0, "a", 14)
        merge.snapshot(1, "a", 14)
        self.assertEqual(merge.stalled(0, dict(merge.written)), [])

    def test_a_clock_that_goes_down_needs_a_new_book(self) -> None:
        self.merge.snapshot(0, "a", 10)
        self.assertIs(self.merge.change(0, "a", 9), Change.HOLE)
        self.assertEqual(self.merge.ended, ["a"])

    def test_a_book_ends_when_every_socket_is_sent_one_behind_it(self) -> None:
        """Clocks started again while the connections stayed open. Nothing carries
        the old book on, and once the new numbers passed the old ones a change
        would have been applied to it."""
        merge = self.merge
        for socket in (0, 1):
            merge.snapshot(socket, "a", 5000)
        self.assertFalse(merge.snapshot(0, "a", 100))
        self.assertEqual(merge.ended, [], "the other socket still has the old one")
        self.assertFalse(merge.snapshot(1, "a", 100))
        self.assertEqual(merge.ended, ["a"])
        self.assertIs(merge.change(0, "a", 5001), Change.EARLY)
        self.assertTrue(merge.snapshot(0, "a", 5002))

    def test_a_socket_that_jumps_over_the_tape_is_not_following_it(self) -> None:
        """The tape's number is a change every socket is sent. One that goes past it
        without it is counting in another numbering, even while the socket that
        wrote it is still there to cover."""
        merge = self.merge
        for socket in (0, 1):
            merge.snapshot(socket, "a", 5000)
        merge.snapshot(0, "a", 100)
        self.assertIs(merge.change(0, "a", 4000), Change.REPEAT)
        self.assertIs(merge.change(0, "a", 5001), Change.HOLE)
        self.assertEqual(merge.ended, [], "the other socket carries it on")
        self.assertIs(merge.change(1, "a", 5003), Change.NEW)

    def test_a_slow_socket_catches_up_through_the_tapes_number(self) -> None:
        merge = self.merge
        merge.snapshot(0, "a", 10)
        for number in (14, 19):
            merge.change(0, "a", number)
        merge.snapshot(1, "a", 14)
        self.assertFalse(merge.covered("a", without=0))
        self.assertIs(merge.change(1, "a", 19), Change.REPEAT)
        self.assertTrue(merge.covered("a", without=0))
        self.assertIs(merge.change(1, "a", 30), Change.NEW)

    def test_clock_zero_is_a_position(self) -> None:
        self.assertTrue(self.merge.snapshot(0, "a", 0))
        self.assertFalse(self.merge.snapshot(1, "a", 0))
        self.assertIs(self.merge.change(1, "a", 3), Change.NEW)


class RepeatsTests(unittest.TestCase):
    def test_equal_updates_are_counted_and_not_collapsed(self) -> None:
        repeats = Repeats(2, seconds=60)
        self.assertTrue(repeats.first(0, "trade", 0.0))
        self.assertTrue(repeats.first(0, "trade", 0.0), "two equal trades did happen")
        self.assertFalse(repeats.first(1, "trade", 0.1))
        self.assertFalse(repeats.first(1, "trade", 0.1))
        self.assertTrue(repeats.first(1, "trade", 0.1))

    def test_memory_is_bounded(self) -> None:
        repeats = Repeats(2, seconds=60)
        for second in range(1000):
            repeats.first(0, second, float(second))
        self.assertLessEqual(len(repeats._seen), 61)


class _Venue:
    """One market's true history: what every position of the book looks like."""

    def __init__(self, rng: random.Random, *, dense: bool) -> None:
        self.events: list[tuple] = []  # (run, number, level, size)
        run, number = 0, rng.choice((0, 1, 50))
        for _ in range(rng.randint(20, 60)):
            if dense and rng.random() < 0.03:
                run, number = run + 1, 0
            number += 1 if dense else rng.choice((0, 0, 1, 3))
            self.events.append((run, max(number, 1), rng.randint(1, 5), rng.random()))

    def book(self, upto: int) -> dict[int, float]:
        return {level: size for _, _, level, size in self.events[:upto]}

    def snapshot_points(self) -> list[int]:
        """Between numbers only: a venue's snapshot holds all of its number."""
        return [
            index for index in range(1, len(self.events) + 1)
            if index == len(self.events) or self.events[index][:2] != self.events[index - 1][:2]
        ]


class InterleavingTests(unittest.TestCase):
    """Whatever arrives in whatever order, the tape's book is one the venue had."""

    def _run(self, seed: int, *, dense: bool) -> tuple[int, int]:
        rng = random.Random(seed)
        venue = _Venue(rng, dense=dense)
        merge = BookMerge(2, dense=dense)
        points = venue.snapshot_points()
        names = [rng.random() for _ in range(100)]  # epochs carry no order
        cursor = [None, None]  # each socket's place in the venue's history
        tape: dict[int, float] | None = None
        at = 0  # how much of the history the tape has shown
        ends = 0

        def settle() -> None:
            nonlocal tape, ends
            if merge.ended:
                merge.ended.clear()
                tape = None
                ends += 1

        def deliver(socket: int, *, lossy: bool) -> None:
            nonlocal tape, at
            if cursor[socket] is None:
                live = max(at, max((c or 0) for c in cursor))
                start = rng.choice([p for p in points if p >= live - 4] or points[-1:])
                run, number, *_ = venue.events[start - 1]
                if merge.snapshot(socket, "m", number, names[run] if dense else None):
                    tape, at = venue.book(start), start
                cursor[socket] = start
                return
            place = cursor[socket]
            if place >= len(venue.events):
                return
            if lossy and rng.random() < 0.08:
                # The very last change is never lost: nothing would follow it to
                # show the hole. The lane's periodic new book covers that case.
                if place + 1 == len(venue.events):
                    return
                cursor[socket] = place + 1  # lost on the way
                if not dense:
                    # Kalshi's own message sequence shows it, and the lane then
                    # replaces the whole socket.
                    merge.lose(socket)
                    cursor[socket] = None
                    settle()
                return
            run, number, level, size = venue.events[place]
            verdict = merge.change(socket, "m", number, names[run] if dense else None)
            cursor[socket] = place + 1
            if verdict is Change.NEW:
                self.assertIsNotNone(tape, "a change was written for a book that is over")
                tape[level] = size
                at = place + 1
                self.assertEqual(tape, venue.book(at), f"seed {seed} at {at}")
            elif verdict is Change.HOLE:
                cursor[socket] = None
            settle()

        for _ in range(250):
            socket = rng.randrange(2)
            if rng.random() < 0.02:
                merge.lose(socket)
                cursor[socket] = None
                settle()
            else:
                deliver(socket, lossy=True)
        # Without further loss both sockets drain, and then nothing is missing.
        for _ in range(300):
            deliver(rng.randrange(2), lossy=False)
        for socket in (0, 1):
            for _ in range(len(venue.events) + 2):
                deliver(socket, lossy=False)
        self.assertEqual(tape, venue.book(len(venue.events)), f"seed {seed} did not finish")
        return ends, at

    def test_dense_numbers(self) -> None:
        ends = sum(self._run(seed, dense=True)[0] for seed in range(3000))
        self.assertGreater(ends, 100, "the runs must include books that ended")

    def test_shared_numbers(self) -> None:
        ends = sum(self._run(seed, dense=False)[0] for seed in range(3000))
        self.assertGreater(ends, 100, "the runs must include books that ended")


if __name__ == "__main__":
    unittest.main()
