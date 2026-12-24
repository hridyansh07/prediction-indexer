from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from splices.common.envelope import VENUE_POLYMARKET
from splices.common.segment import read_seal, seal_path_for
from splices.common.spool import Spool, spool_files
from splices.polymarket.splice import BackoffPolicy, PolymarketSplice
from targeter.targets import Target, load_targets, write_targets


class _FakeSocket:
    """Replays a scripted message sequence, then raises to end the connection."""

    def __init__(self, messages, *, fail_with=None):
        self._messages = list(messages)
        self._fail_with = fail_with
        self.sent = []

    async def send(self, message):
        self.sent.append(message)

    async def recv(self):
        if self._messages:
            return self._messages.pop(0)
        if self._fail_with is not None:
            raise self._fail_with
        await asyncio.sleep(3600)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False


def _factory(*sockets):
    queue = list(sockets)

    def build(_url):
        return queue.pop(0) if queue else _FakeSocket([], fail_with=RuntimeError("exhausted"))

    return build


def _records(root: Path) -> list[dict]:
    rows = []
    for path in spool_files(root, VENUE_POLYMARKET):
        rows.extend(json.loads(line) for line in path.read_text().splitlines() if line.strip())
    return rows


class _SpliceCase(unittest.TestCase):
    def setUp(self) -> None:
        self._directory = tempfile.TemporaryDirectory()
        self.root = Path(self._directory.name)
        self.targets = self.root / "targets.json"
        write_targets(self.targets, venue="polymarket",
                      targets=[Target("asset-1"), Target("asset-2")])
        self.addCleanup(self._directory.cleanup)

    def _splice(self, *sockets, **kwargs):
        spool = Spool(self.root / "spool", VENUE_POLYMARKET)
        return PolymarketSplice(
            spool, self.targets,
            connect_factory=_factory(*sockets),
            backoff=BackoffPolicy(initial_seconds=0.0, maximum_seconds=0.0, jitter=0.0),
            heartbeat_seconds=3600.0,
            loop_wake_seconds=0.01,
            **{"sockets": 1, "socket_stagger_seconds": 0.0, **kwargs},
        )


class SpliceTests(_SpliceCase):
    def test_every_frame_becomes_one_record_including_unknown_shapes(self) -> None:
        """Only a repeat is left out. A message it cannot interpret is still the
        only copy that will ever exist."""
        socket = _FakeSocket(
            ['{"event_type":"book"}', "PONG", '{"event_type":"never_seen_before"}'],
            fail_with=ConnectionError("closed"),
        )
        splice = self._splice(socket)
        asyncio.run(splice.run(max_connections=1))

        frames = [r for r in _records(self.root / "spool") if r["kind"] == "venue_frame"]
        self.assertEqual([r["raw_payload"] for r in frames],
                         ['{"event_type":"book"}', "PONG", '{"event_type":"never_seen_before"}'])

    def test_subscription_is_sent_with_the_target_assets(self) -> None:
        socket = _FakeSocket([], fail_with=ConnectionError("closed"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        self.assertEqual(json.loads(socket.sent[0]),
                         {"assets_ids": ["asset-1", "asset-2"], "type": "market"})

    def test_lifecycle_records_bracket_the_frames(self) -> None:
        socket = _FakeSocket(['{"a":1}'], fail_with=ConnectionError("boom"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        events = [json.loads(r["raw_payload"])["event"]
                  for r in _records(self.root / "spool") if r["kind"] != "venue_frame"]
        self.assertEqual(events[0], "connection_opened")
        self.assertIn("subscription_sent", events)
        self.assertIn("socket_closed", events)
        self.assertEqual(events[-1], "connection_closed")

    def test_failure_is_recorded_as_a_fault_not_swallowed(self) -> None:
        socket = _FakeSocket([], fail_with=ConnectionError("network went away"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        faults = [r for r in _records(self.root / "spool") if r["kind"] == "fault"]
        self.assertEqual(len(faults), 1)
        detail = json.loads(faults[0]["raw_payload"])
        self.assertEqual(detail["error_type"], "ConnectionError")
        self.assertIn("network went away", detail["error"])

    def test_reconnect_opens_a_new_epoch_and_restarts_local_counter(self) -> None:
        """Carrying an epoch across a reconnect would let a delta from the new
        socket fold onto a book assembled from the old one."""
        first = _FakeSocket(['{"a":1}'], fail_with=ConnectionError("drop"))
        second = _FakeSocket(['{"b":2}'], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(first, second).run(max_connections=2))

        rows = _records(self.root / "spool")
        epochs = list(dict.fromkeys(r["connection_epoch"] for r in rows))
        self.assertEqual(len(epochs), 2)
        for epoch in epochs:
            counters = [r["local_counter"] for r in rows if r["connection_epoch"] == epoch]
            self.assertEqual(counters, list(range(1, len(counters) + 1)))

    def test_a_reconnect_does_not_roll_the_segment(self) -> None:
        """The invariant phase 2 exists to establish, at the splice level.

        The old layout was one file per connection, so a reconnect rolled a
        file. A segment is a wall-clock window now, so both epochs land in one —
        and the marker between their independent `local_counter` runs is the
        `connection_epoch` on every record, which both readers already key on.
        """
        first = _FakeSocket(['{"a":1}'], fail_with=ConnectionError("drop"))
        second = _FakeSocket(['{"b":2}'], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(first, second).run(max_connections=2))

        segments = spool_files(self.root / "spool", VENUE_POLYMARKET)
        self.assertEqual(len(segments), 1, "two connections, one segment")

        rows = _records(self.root / "spool")
        epochs = list(dict.fromkeys(r["connection_epoch"] for r in rows))
        self.assertEqual(len(epochs), 2)
        seal = read_seal(seal_path_for(segments[0]))
        self.assertEqual(seal["epochs"], epochs, "the seal names every epoch it holds")
        self.assertTrue(seal["delivery_index_dense"], "dense across the epoch change")

    def test_delivery_index_is_dense_and_global_across_epochs(self) -> None:
        """Our sequence is the authoritative one; it must not restart when a
        venue connection does."""
        first = _FakeSocket(['{"a":1}'], fail_with=ConnectionError("drop"))
        second = _FakeSocket(['{"b":2}'], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(first, second).run(max_connections=2))

        indices = [r["delivery_index"] for r in _records(self.root / "spool")]
        self.assertEqual(indices, list(range(1, len(indices) + 1)))

    def test_restart_continues_the_delivery_index(self) -> None:
        first = _FakeSocket(['{"a":1}'], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(first).run(max_connections=1))
        written = len(_records(self.root / "spool"))

        second = _FakeSocket(['{"b":2}'], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(second).run(max_connections=1))

        indices = [r["delivery_index"] for r in _records(self.root / "spool")]
        self.assertEqual(indices, list(range(1, len(indices) + 1)))
        self.assertGreater(len(indices), written)

    def test_frame_records_carry_an_unsequenced_cursor(self) -> None:
        """Polymarket numbers each asset and not its messages, so the only cursor
        over messages is ours, and it is labelled as such."""
        socket = _FakeSocket(['{"a":1}'], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        frame = next(r for r in _records(self.root / "spool") if r["kind"] == "venue_frame")
        self.assertEqual(frame["source_cursor"]["type"], "unsequenced")
        self.assertEqual(frame["source_cursor"]["counter"], frame["local_counter"])

    def test_control_records_carry_a_null_cursor(self) -> None:
        socket = _FakeSocket([], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        control = next(r for r in _records(self.root / "spool") if r["kind"] == "control")
        self.assertIsNone(control["source_cursor"])

    def test_a_target_change_is_made_on_the_open_connection(self) -> None:
        """Reconnecting for it would end every other book, which used to be nearly
        every gap there was."""
        socket = _FakeSocket([])

        async def scenario() -> int:
            splice = self._splice(socket, target_poll_seconds=0.0, subscribe_gap_seconds=0.0)
            task = asyncio.ensure_future(splice.run(stop_after_seconds=0.3))
            await asyncio.sleep(0.05)
            write_targets(self.targets, venue="polymarket",
                          targets=[Target("asset-1"), Target("asset-3")])
            await task
            return splice.connections

        self.assertEqual(asyncio.run(scenario()), 1)
        self.assertEqual([json.loads(message) for message in socket.sent], [
            {"assets_ids": ["asset-1", "asset-2"], "type": "market"},
            {"assets_ids": ["asset-2"], "operation": "unsubscribe"},
            {"assets_ids": ["asset-3"], "operation": "subscribe"},
        ])
        events = [json.loads(r["raw_payload"]) for r in _records(self.root / "spool")
                  if r["kind"] == "control"]
        change = next(e for e in events if e["event"] == "subscription_updated")
        self.assertEqual((change["added"], change["removed"]), (["asset-3"], ["asset-2"]))
        names = [e["event"] for e in events]
        self.assertEqual(names.count("connection_opened"), 1)
        self.assertEqual(names.count("subscription_sent"), 2)

    def test_metadata_change_is_recorded_without_reconnecting(self) -> None:
        socket = _FakeSocket([], fail_with=None)

        async def scenario() -> int:
            splice = self._splice(socket, target_poll_seconds=0.0)
            task = asyncio.ensure_future(splice.run(max_connections=2))
            await asyncio.sleep(0.05)
            write_targets(
                self.targets,
                venue="polymarket",
                targets=[
                    Target(
                        "asset-1",
                        resolution={"catalogue_record": {"description": "new rules"}},
                    ),
                    Target("asset-2"),
                ],
            )
            await asyncio.sleep(0.15)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            return splice.connections

        connections = asyncio.run(scenario())
        changes = [
            json.loads(record["raw_payload"])
            for record in _records(self.root / "spool")
            if record["kind"] == "control"
            and json.loads(record["raw_payload"])["event"] == "target_metadata_changed"
        ]
        self.assertTrue(changes)
        self.assertEqual(connections, 1)

    def test_unreadable_targets_do_not_take_down_a_live_connection(self) -> None:
        socket = _FakeSocket([], fail_with=None)

        async def scenario() -> None:
            splice = self._splice(socket, target_poll_seconds=0.0)
            task = asyncio.ensure_future(splice.run(max_connections=1))
            await asyncio.sleep(0.05)
            self.targets.write_text("{ not json")
            await asyncio.sleep(0.15)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        asyncio.run(scenario())
        rows = _records(self.root / "spool")
        events = [json.loads(r["raw_payload"])["event"] for r in rows if r["kind"] == "fault"]
        self.assertIn("targets_unreadable", events)


def _level(asset: str, seq: int, *, price: str = "0.5", size: str = "1", epoch: str = "e") -> str:
    return (f'{{"asset_id": "{asset}", "price": "{price}", "size": "{size}", '
            f'"side": "BUY", "seq": {seq}, "epoch": "{epoch}"}}')


def _change(*levels: str) -> str:
    return (f'{{"market": "m", "price_changes": [{", ".join(levels)}], '
            '"timestamp": "1", "event_type": "price_change"}')


def _book(asset: str, seq: int, *, epoch: str = "e") -> str:
    return json.dumps({"event_type": "book", "asset_id": asset, "seq": seq, "epoch": epoch,
                       "bids": [], "asks": []})


class MergedFrameTests(_SpliceCase):
    """What one message leaves on the tape once another socket has been heard."""

    def setUp(self) -> None:
        super().setUp()
        self.splice = self._splice(sockets=2)
        self.splice._use_targets(load_targets(self.targets, venue="polymarket"))
        self.sockets = [self.splice.new_socket(index, 0.0) for index in (0, 1)]
        self.splice._open = dict(enumerate(self.sockets))

    def take(self, socket: int, text: str) -> str | None:
        kept = self.splice.merge_frame(self.sockets[socket], text)
        return kept[1] if kept else None

    def test_a_message_partly_on_the_tape_keeps_the_exact_text_of_the_rest(self) -> None:
        """An old level written after a newer one would corrupt the book."""
        for socket in (0, 1):
            self.take(socket, f'[{_book("asset-1", 5)}, {_book("asset-2", 8)}]')
        self.assertIsNotNone(self.take(0, _change(_level("asset-1", 6))))
        # Odd spacing and digits, to show that nothing is written out again.
        fresh = '{"asset_id":"asset-2" ,"price":"0.50","size":"1.0","seq":9,"epoch":"e"}'
        self.assertEqual(self.take(1, _change(_level("asset-1", 6), fresh)), _change(fresh))
        self.assertIsNone(self.take(0, _change(fresh)))
        self.assertEqual(self.sockets[1].counts["trimmed"], 1)

    def test_only_the_new_books_of_an_array_are_kept(self) -> None:
        self.take(0, f'[{_book("asset-1", 5)}]')
        both = f'[{_book("asset-1", 5)},{_book("asset-2", 8)}]'
        self.assertEqual(self.take(1, both), f'[{_book("asset-2", 8)}]')

    def test_an_entry_for_a_market_nobody_asked_for_stays_with_its_message(self) -> None:
        self.take(0, _book("asset-1", 5))
        message = _change(_level("asset-1", 6), _level("the-other-outcome", 70))
        self.assertEqual(self.take(0, message), message)
        self.assertIsNone(self.take(0, _change(_level("the-other-outcome", 71))))

    def test_equal_trades_are_counted(self) -> None:
        trade = '{"event_type":"last_trade_price","asset_id":"asset-1","price":"0.5"}'
        self.assertEqual([self.take(0, trade), self.take(0, trade)], [trade, trade])
        self.assertEqual([self.take(1, trade), self.take(1, trade)], [None, None])

    def test_a_hole_ends_the_book_and_asks_this_socket_for_a_new_one(self) -> None:
        self.take(0, _book("asset-1", 5))
        self.assertIsNone(self.take(0, _change(_level("asset-1", 7))))
        self.assertEqual(self.splice.merge.ended, ["asset-1"])
        self.assertIn("asset-1", self.sockets[0].ask)


class ChunkedSubscriptionTests(unittest.TestCase):
    """One large `market` frame is silently under-served by the venue (an
    800-asset frame got books for under 1% of its assets on 2026-12-19), so a
    subscription leaves in bounded chunks while the loop keeps receiving."""

    def setUp(self) -> None:
        self._directory = tempfile.TemporaryDirectory()
        self.root = Path(self._directory.name)
        self.targets = self.root / "targets.json"
        self.assets = [f"asset-{index:03d}" for index in range(7)]
        write_targets(self.targets, venue="polymarket",
                      targets=[Target(asset) for asset in self.assets])
        self.addCleanup(self._directory.cleanup)

    def _splice(self, *sockets, gap=0.0, **kwargs):
        spool = Spool(self.root / "spool", VENUE_POLYMARKET)
        return PolymarketSplice(
            spool, self.targets,
            connect_factory=_factory(*sockets),
            backoff=BackoffPolicy(initial_seconds=0.0, maximum_seconds=0.0, jitter=0.0),
            heartbeat_seconds=3600.0,
            loop_wake_seconds=0.01,
            subscribe_chunk_assets=3,
            subscribe_gap_seconds=gap,
            subscribe_gap_jitter=0.0,
            sockets=1,
            **kwargs,
        )

    def test_no_message_carries_more_than_one_chunk(self) -> None:
        socket = _FakeSocket([])
        asyncio.run(self._splice(socket).run(stop_after_seconds=0.3))
        sent = [json.loads(message) for message in socket.sent]
        self.assertEqual(sent[0], {"assets_ids": self.assets[:3], "type": "market"})
        self.assertEqual(sent[1:], [
            {"assets_ids": self.assets[3:6], "operation": "subscribe"},
            {"assets_ids": self.assets[6:], "operation": "subscribe"},
        ])

    def test_subscription_sent_is_recorded_once_after_the_last_chunk(self) -> None:
        socket = _FakeSocket([])
        asyncio.run(self._splice(socket).run(stop_after_seconds=0.3))
        events = [json.loads(r["raw_payload"])["event"]
                  for r in _records(self.root / "spool") if r["kind"] == "control"]
        self.assertEqual(events.count("subscription_sent"), 1)
        detail = next(json.loads(r["raw_payload"]) for r in _records(self.root / "spool")
                      if r["kind"] == "control"
                      and json.loads(r["raw_payload"])["event"] == "subscription_sent")
        self.assertEqual(detail["target_count"], len(self.assets))

    def test_frames_are_received_while_chunks_are_still_pending(self) -> None:
        socket = _FakeSocket(['{"event_type":"book","asset_id":"asset-000"}'])
        asyncio.run(self._splice(socket, gap=0.05).run(stop_after_seconds=0.4))
        rows = _records(self.root / "spool")
        order = [
            "frame" if r["kind"] == "venue_frame" else json.loads(r["raw_payload"])["event"]
            for r in rows
        ]
        self.assertLess(order.index("frame"), order.index("subscription_sent"))
        self.assertEqual(len(socket.sent), 3)

    def test_a_reconnect_restarts_the_subscription_from_the_first_chunk(self) -> None:
        first = _FakeSocket([], fail_with=ConnectionError("drop"))
        second = _FakeSocket([])
        asyncio.run(self._splice(first, second, gap=10.0).run(stop_after_seconds=0.3))
        self.assertEqual([json.loads(m) for m in first.sent],
                         [{"assets_ids": self.assets[:3], "type": "market"}])
        self.assertEqual(json.loads(second.sent[0]),
                         {"assets_ids": self.assets[:3], "type": "market"})

    def test_a_small_subscription_is_still_one_market_message(self) -> None:
        write_targets(self.targets, venue="polymarket", targets=[Target("only")])
        socket = _FakeSocket([])
        asyncio.run(self._splice(socket).run(stop_after_seconds=0.1))
        self.assertEqual([json.loads(m) for m in socket.sent],
                         [{"assets_ids": ["only"], "type": "market"}])

    def test_chunk_and_gap_settings_are_validated(self) -> None:
        spool = Spool(self.root / "spool", VENUE_POLYMARKET)
        for bad in ({"subscribe_chunk_assets": 0}, {"subscribe_gap_seconds": -1.0},
                    {"subscribe_gap_jitter": 1.0}):
            with self.subTest(bad), self.assertRaises(ValueError):
                PolymarketSplice(spool, self.targets, **bad)


if __name__ == "__main__":
    unittest.main()
