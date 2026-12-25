"""The lane: several sockets, one tape, and books that outlive any one of them."""

from __future__ import annotations

import asyncio
import errno
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from splices.common.arrival import Arrival
from splices.common.base import BackoffPolicy
from splices.common.spool import Spool, spool_files
from splices.polymarket.splice import PolymarketSplice
from targeter.targets import Target, write_targets


def book(asset: str, seq: int, epoch: str = "e") -> str:
    return json.dumps({"event_type": "book", "asset_id": asset, "seq": seq, "epoch": epoch})


def change(asset: str, seq: int, epoch: str = "e") -> str:
    entry = {"asset_id": asset, "price": "0.5", "size": str(seq), "seq": seq, "epoch": epoch}
    return json.dumps({"event_type": "price_change", "price_changes": [entry]})


class Wire:
    """A connection the test feeds by hand."""

    def __init__(self) -> None:
        self.sent: list[dict] = []
        self._queue: asyncio.Queue = asyncio.Queue()

    def feed(self, *frames) -> None:
        for frame in frames:
            self._queue.put_nowait(frame)

    async def send(self, message: str) -> None:
        self.sent.append(message if message == "PING" else json.loads(message))

    async def recv(self) -> str:
        frame = await self._queue.get()
        if isinstance(frame, Exception):
            raise frame
        return frame

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False


class LaneTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.targets = self.root / "targets.json"
        self._write("a", "b")
        self.wires: list[Wire] = []

    def _write(self, *assets: str) -> None:
        write_targets(self.targets, venue="polymarket", targets=[Target(a) for a in assets])

    def _connect(self, _url: str) -> Wire:
        self.wires.append(Wire())
        return self.wires[-1]

    def run_lane(self, script, **kwargs) -> PolymarketSplice:
        options = {
            "sockets": 2, "socket_stagger_seconds": 0.0, "heartbeat_seconds": 0.0,
            "loop_wake_seconds": 0.01, "target_poll_seconds": 0.02,
            "subscribe_gap_seconds": 0.0, **kwargs,
        }

        async def main() -> PolymarketSplice:
            splice = PolymarketSplice(
                Spool(self.root / "spool", "polymarket"), self.targets,
                connect_factory=self._connect,
                backoff=BackoffPolicy(initial_seconds=0.02, maximum_seconds=0.02, jitter=0.0),
                **options,
            )
            task = asyncio.ensure_future(splice.run())
            await self.settle()
            try:
                await script(splice)
                await self.settle()
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            return splice

        return asyncio.run(main())

    @staticmethod
    async def settle(seconds: float = 0.06) -> None:
        await asyncio.sleep(seconds)

    def rows(self) -> list[dict]:
        return [
            json.loads(line)
            for path in spool_files(self.root / "spool", "polymarket")
            for line in path.read_text().splitlines()
        ]

    def frames(self) -> list[str]:
        return [row["raw_payload"] for row in self.rows() if row["kind"] == "venue_frame"]

    def events(self, *names: str) -> list[dict]:
        found = [json.loads(r["raw_payload"]) for r in self.rows() if r["kind"] != "venue_frame"]
        return [event for event in found if event["event"] in names]

    def ended(self) -> list[list[str]]:
        """Books that ended while the lane ran. Stopping it ends the rest."""
        found = self.events("books_ended", "connection_closing")
        names = [event["event"] for event in found]
        return [event["asset_ids"] for event in found[: names.index("connection_closing")]]

    def test_the_copy_that_is_written_keeps_its_own_arrival(self) -> None:
        """And only messages have one, so every other record stays as it was."""
        async def script(_splice) -> None:
            one, two = self.wires
            for number, wire in enumerate(self.wires):
                wire.arrival = Arrival(None, 100 + number)
                wire.feed(book("a", 1))
            await self.settle()
            two.arrival = Arrival(7, 8)
            two.feed(change("a", 2))
            await self.settle()
            one.arrival = None
            one.feed(change("a", 2), change("a", 3))

        self.run_lane(script)
        rows = [row for row in self.rows() if row["kind"] == "venue_frame"]
        self.assertEqual(self.frames(), [book("a", 1), change("a", 2), change("a", 3)])
        self.assertEqual([row["envelope_version"] for row in rows], [3, 3, 2])
        self.assertIn(rows[0]["kernel_ns"], (100, 101))
        self.assertEqual((rows[1]["hardware_ns"], rows[1]["kernel_ns"]), (7, 8))
        self.assertEqual(
            {row["envelope_version"] for row in self.rows() if row["kind"] != "venue_frame"}, {2}
        )

    def test_a_socket_lost_mid_stream_costs_nothing(self) -> None:
        """The point of the second one."""
        async def script(_splice) -> None:
            one, two = self.wires
            for wire in (one, two):
                wire.feed(book("a", 1), book("b", 1), change("a", 2))
            await self.settle()
            one.feed(change("a", 3), ConnectionError("drop"))
            await self.settle(0.01)
            two.feed(change("a", 3), change("a", 4), change("b", 2))
            await self.settle()
            again = self.wires[2]
            again.feed(book("a", 4), book("b", 2), change("a", 5))
            two.feed(change("a", 5))

        self.run_lane(script)
        self.assertEqual(self.frames(), [
            book("a", 1), book("b", 1), change("a", 2), change("a", 3), change("a", 4),
            change("b", 2), change("a", 5),
        ])
        self.assertEqual(len(self.events("connection_opened")), 1)
        self.assertEqual(len({row["connection_epoch"] for row in self.rows()}), 1)
        self.assertEqual(self.ended(), [])
        self.assertEqual([r["local_counter"] for r in self.rows()],
                         list(range(1, len(self.rows()) + 1)))

    def test_a_book_only_the_lost_socket_had_is_over(self) -> None:
        async def script(_splice) -> None:
            one, two = self.wires
            one.feed(book("a", 1), book("b", 1))
            two.feed(book("a", 1))
            await self.settle()
            one.feed(ConnectionError("drop"))

        self.run_lane(script)
        self.assertEqual(self.ended(), [["b"]])
        names = [e["event"] for e in self.events("socket_closed", "books_ended")]
        self.assertEqual(names[:2], ["socket_closed", "books_ended"])

    def test_the_connection_closes_with_the_last_socket_and_reopens(self) -> None:
        async def script(_splice) -> None:
            for wire in self.wires[:2]:
                wire.feed(book("a", 1))
            await self.settle()
            for wire in self.wires[:2]:
                wire.feed(ConnectionError("drop"))
            await self.settle(0.1)
            self.wires[-1].feed(book("a", 1))

        self.run_lane(script)
        self.assertEqual(
            [e["event"] for e in self.events("connection_opened", "connection_closed")],
            ["connection_opened", "connection_closed"] * 2,
        )
        self.assertEqual(self.frames(), [book("a", 1)] * 2)
        self.assertEqual(len({row["connection_epoch"] for row in self.rows()}), 2)

    def test_a_target_change_leaves_every_other_book_alone(self) -> None:
        async def script(_splice) -> None:
            for wire in self.wires:
                wire.feed(book("a", 1), book("b", 1))
            await self.settle()
            self._write("a", "c")
            await self.settle(0.1)
            for wire in self.wires:
                wire.feed(change("b", 2), change("a", 2), book("c", 9), change("c", 10))

        splice = self.run_lane(script)
        self.assertEqual(splice.connections, 2)
        self.assertEqual(self.frames(), [
            book("a", 1), book("b", 1), change("a", 2), book("c", 9), change("c", 10),
        ])
        self.assertEqual(len(self.events("subscription_updated")), 1, "written once for the lane")
        for wire in self.wires:
            self.assertEqual(wire.sent[1:], [
                {"assets_ids": ["b"], "operation": "unsubscribe"},
                {"assets_ids": ["c"], "operation": "subscribe"},
            ])

    def test_a_market_taken_out_and_put_back_gets_a_new_book(self) -> None:
        """Its subscription never ended, so nothing would send one unasked."""
        async def script(splice) -> None:
            for wire in self.wires:
                wire.feed(book("a", 1), book("b", 1))
            await self.settle()
            with mock.patch.object(splice, "change_subscription",
                                   new=mock.AsyncMock(return_value=False)):
                self._write("a")
                await self.settle()
                self._write("a", "b")
                await self.settle()

        self.run_lane(script)
        for wire in self.wires:
            self.assertEqual(wire.sent[1:], [
                {"assets_ids": ["b"], "operation": "unsubscribe"},
                {"assets_ids": ["b"], "operation": "subscribe"},
            ])

    def test_a_silent_socket_is_replaced_and_a_quiet_lane_is_not(self) -> None:
        async def script(_splice) -> None:
            one, two = self.wires
            for wire in (one, two):
                wire.feed(book("a", 1))
            await self.settle(0.3)
            self.assertEqual(len(self.wires), 2, "silence on both sides is a quiet market")
            one.feed(book("a", 1))
            await self.settle(0.3)
            self.assertEqual(len(self.wires), 2, "a book sent to one is not owed to the other")
            one.feed(change("a", 2))
            await self.settle(0.3)

        self.run_lane(script, silence_seconds=0.15)
        self.assertEqual(len(self.wires), 3)
        closed = [e for e in self.events("socket_closed") if e["error"]]
        self.assertEqual([e["error_type"] for e in closed], ["SocketFault"])
        self.assertEqual(self.ended(), [])

    def test_a_market_that_stopped_on_one_socket_is_asked_for_again(self) -> None:
        async def script(_splice) -> None:
            one, two = self.wires
            for wire in (one, two):
                wire.feed(book("a", 1), book("b", 1))
            await self.settle()
            for seq in range(2, 12):
                one.feed(change("a", seq), change("b", seq))
                two.feed(change("b", seq))
                await self.settle(0.02)

        self.run_lane(script, snapshot_sweep_seconds=0.05)
        self.assertEqual(self.wires[0].sent[1:], [])
        self.assertIn({"assets_ids": ["a"], "operation": "subscribe"}, self.wires[1].sent)
        self.assertEqual(self.ended(), [])

    def test_an_old_book_is_replaced_from_one_socket_while_the_other_has_it(self) -> None:
        async def script(_splice) -> None:
            for wire in self.wires:
                wire.feed(book("a", 1), change("a", 2))
            await self.settle(0.3)

        self.run_lane(script, snapshot_max_age_seconds=0.15, snapshot_sweep_seconds=0.05)
        asked = [wire for wire in self.wires if len(wire.sent) > 1]
        self.assertEqual(len(asked), 1)
        self.assertEqual([e["reason"] for e in self.events("books_requested")], ["old"])
        self.assertEqual(self.ended(), [])

    def test_a_full_writer_queue_never_costs_a_connection(self) -> None:
        async def script(splice) -> None:
            for wire in self.wires:
                wire.feed(book("a", 1))
            await self.settle()
            real, held = splice.spool.append, asyncio.Event()

            async def append(record):
                await held.wait()
                return await real(record)

            with mock.patch.object(splice.spool, "append", append):
                for wire in self.wires:
                    wire.feed(change("a", 2), "PONG")
                await self.settle(0.4)
                held.set()
                await self.settle()

        splice = self.run_lane(script, heartbeat_seconds=0.1, silence_seconds=0.1)
        self.assertEqual(splice.connections, 2)

    def test_an_emptied_list_closes_the_sockets_until_it_is_filled(self) -> None:
        """Kalshi takes a subscription whose last market was removed to mean every
        market there is, so none may be left open."""
        async def script(_splice) -> None:
            for wire in self.wires:
                wire.feed(book("a", 1), book("b", 1))
            await self.settle()
            self._write()
            await self.settle(0.15)
            self.assertEqual(len(self.wires), 2)
            self._write("a")
            await self.settle(0.15)
            self.assertEqual(len(self.wires), 4)

        self.run_lane(script)
        reasons = [event["reason"] for event in self.events("socket_closed")]
        self.assertEqual(reasons, ["no_targets"] * 2 + ["cancelled"] * 2)
        self.assertEqual(len(self.events("connection_opened")), 2)

    def test_a_list_emptied_while_connecting_subscribes_to_nothing(self) -> None:
        gate = asyncio.Event()

        class Slow(Wire):
            async def __aenter__(self):
                await gate.wait()
                return self

        def connect(_url: str) -> Wire:
            self.wires.append(Slow())
            return self.wires[-1]

        async def script(_splice) -> None:
            self._write()
            await self.settle(0.1)
            gate.set()
            await self.settle(0.1)

        self._connect = connect
        self.run_lane(script)
        self.assertEqual([wire.sent for wire in self.wires], [[], []])

    def test_a_dead_writer_ends_the_lane(self) -> None:
        """The process has to exit, or nothing will ever restart it. With a full
        queue one socket is waiting on the writer while it holds the tape."""
        def fail(*_args) -> None:
            time.sleep(0.05)
            raise OSError(errno.ENOSPC, "No space left on device")

        for part, capacity in (("write", 20_000), ("write", 4), ("seal", 4)):
            with self.subTest(part=part, capacity=capacity):
                async def main() -> None:
                    root = self.root / f"{part}-{capacity}"
                    wires = [Wire(), Wire()]
                    ready = iter(wires)
                    splice = PolymarketSplice(
                        Spool(root, "polymarket", queue_capacity=capacity), self.targets,
                        connect_factory=lambda _url: next(ready, None) or Wire(),
                        sockets=2, socket_stagger_seconds=0.0, heartbeat_seconds=0.0,
                        loop_wake_seconds=0.01,
                    )
                    task = asyncio.ensure_future(splice.run())
                    await self.settle()
                    writer = splice.spool._writer
                    if part == "write":
                        writer.segment.write_batch = fail
                    else:
                        writer._apply = fail
                    wires[0].feed(book("a", 1), *(change("a", n) for n in range(2, 60)))
                    wires[1].feed(book("b", 1), *(change("b", n) for n in range(2, 60)))
                    done, _ = await asyncio.wait({task}, timeout=2.0)
                    self.assertTrue(done, "still running")
                    self.assertIsInstance(task.exception(), OSError)

                asyncio.run(main())

    def test_no_reply_to_heartbeats_replaces_the_socket(self) -> None:
        async def script(_splice) -> None:
            await self.settle(0.3)

        self.run_lane(script, sockets=1, heartbeat_seconds=0.05)
        self.assertGreater(len(self.wires), 1)
        self.assertIn("heartbeats", self.events("socket_closed")[0]["error"])

    def test_reports_account_for_every_frame(self) -> None:
        async def script(_splice) -> None:
            one, two = self.wires
            one.feed(book("a", 1), change("a", 2))
            await self.settle()
            two.feed(change("a", 2), book("a", 2), change("a", 3), change("a", 5))

        self.run_lane(script)
        reports = {e["socket"]: e for e in self.events("socket_report")}
        self.assertEqual((reports[0]["frames"], reports[0]["written"]), (2, 2))
        second = reports[1]
        self.assertEqual(
            (second["frames"], second["written"], second["repeats"], second["early"],
             second["holes"]),
            (4, 1, 1, 1, 1),
        )

    def test_socket_count_is_validated(self) -> None:
        for bad in (0, -1, 1.5, True):
            with self.subTest(bad), self.assertRaises(ValueError):
                PolymarketSplice(Spool(self.root / "x", "polymarket"), self.targets, sockets=bad)


if __name__ == "__main__":
    unittest.main()
