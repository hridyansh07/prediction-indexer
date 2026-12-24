from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cryptography.hazmat.primitives.asymmetric import rsa

from splices.common.base import BackoffPolicy
from splices.common.envelope import VENUE_KALSHI
from splices.common.spool import Spool, spool_files
from splices.kalshi.auth import KalshiCredentials, KalshiCredentialsError
from splices.kalshi.splice import KalshiSplice
from targeter.targets import Target, write_targets


class _FakeSocket:
    def __init__(self, messages, *, fail_with=None):
        self._messages = list(messages)
        self._fail_with = fail_with
        self.sent = []
        self.recv_calls = 0

    async def send(self, message):
        self.sent.append(message)

    async def recv(self):
        self.recv_calls += 1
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
    for path in spool_files(root, VENUE_KALSHI):
        rows.extend(json.loads(line) for line in path.read_text().splitlines() if line.strip())
    return rows


TICKER_A = "KXBTCD-26JUL2904-T72299.99"
TICKER_B = "KXBTCD-26JUL2904-T71299.99"


def _delta(sid: int, seq: int, clock: int, ticker: str = TICKER_A) -> str:
    return json.dumps(
        {
            "type": "orderbook_delta",
            "sid": sid,
            "seq": seq,
            "msg": {"market_ticker": ticker, "price_dollars": "0.51", "delta_fp": "3.00",
                    "side": "yes", "clock": clock},
        }
    )


def _snapshot(sid: int, seq: int, clock: int, ticker: str = TICKER_A) -> str:
    return json.dumps(
        {
            "type": "orderbook_snapshot",
            "sid": sid,
            "seq": seq,
            "msg": {"market_ticker": ticker, "yes_dollars_fp": [["0.51", "3.00"]],
                    "clock": clock},
        }
    )


def _subscribed(sid: int, *, channel: str = "orderbook_delta", command_id: int = 1) -> str:
    return json.dumps(
        {"id": command_id, "type": "subscribed", "msg": {"channel": channel, "sid": sid}}
    )


ACKNOWLEDGED = [
    _subscribed(1), _subscribed(2, channel="trade"), _subscribed(3, channel="ticker"),
]


def _error(command_id: int, code: int, reason: str) -> str:
    return json.dumps(
        {"type": "error", "id": command_id, "msg": {"code": code, "msg": reason}}
    )


class _KalshiSpliceCase(unittest.TestCase):
    """A temp spool, a two-market targets file, and a throwaway signing key."""

    def setUp(self) -> None:
        self._directory = tempfile.TemporaryDirectory()
        self.root = Path(self._directory.name)
        self.targets = self.root / "targets.json"
        write_targets(
            self.targets,
            venue="kalshi",
            targets=[Target(TICKER_A), Target(TICKER_B)],
        )
        self.addCleanup(self._directory.cleanup)
        self.credentials = KalshiCredentials(
            key_id="test-key",
            private_key=rsa.generate_private_key(public_exponent=65537, key_size=2048),
        )

    def _splice(self, *sockets, **kwargs):
        spool = Spool(self.root / "spool", VENUE_KALSHI)
        return KalshiSplice(
            spool,
            self.targets,
            connect_factory=_factory(*sockets),
            credentials=self.credentials,
            backoff=BackoffPolicy(initial_seconds=0.0, maximum_seconds=0.0, jitter=0.0),
            loop_wake_seconds=0.01,
            **{"sockets": 1, "socket_stagger_seconds": 0.0, **kwargs},
        )

    def _frames(self) -> list[dict]:
        return [r for r in _records(self.root / "spool") if r["kind"] == "venue_frame"]

    def _events(self, name: str) -> list[dict]:
        rows = [json.loads(r["raw_payload"]) for r in _records(self.root / "spool")
                if r["kind"] != "venue_frame"]
        return [row for row in rows if row["event"] == name]


class KalshiSpliceTests(_KalshiSpliceCase):
    def test_one_subscription_covers_every_target(self) -> None:
        """`seq` is per subscription, so splitting the ladder across several
        subscriptions would give N independent sequences and lose the only
        property that lets the ingester prove a dropped message."""
        socket = _FakeSocket([], fail_with=ConnectionError("closed"))
        asyncio.run(self._splice(socket).run(max_connections=1))

        self.assertEqual(len(socket.sent), 1)
        command = json.loads(socket.sent[0])
        self.assertEqual(command["cmd"], "subscribe")
        self.assertEqual(
            command["params"]["market_tickers"],
            ["KXBTCD-26JUL2904-T72299.99", "KXBTCD-26JUL2904-T71299.99"],
        )
        self.assertIn("orderbook_delta", command["params"]["channels"])
        self.assertTrue(command["params"]["send_initial_snapshot"])

    def test_frames_never_carry_the_sockets_own_sequence(self) -> None:
        """`seq` numbers one socket's messages. The tape holds several sockets'
        with the repeats taken out, so the ingester would read it as loss."""
        socket = _FakeSocket([_snapshot(7, 1, 10), _delta(7, 2, 12)],
                             fail_with=ConnectionError("closed"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        self.assertEqual(
            [(r["source_cursor"]["type"], r["source_cursor"]["counter"] == r["local_counter"])
             for r in self._frames()],
            [("unsequenced", True)] * 2,
        )

    def test_a_gap_in_the_sockets_sequence_replaces_that_socket(self) -> None:
        """The missing message could be for any market, so nothing that follows it
        may touch a book. A trade is complete in itself and is kept."""
        trade = json.dumps({"type": "trade", "sid": 2, "seq": 9, "msg": {"trade_id": "t"}})
        first = _FakeSocket([_snapshot(7, 1, 10), _delta(7, 3, 14), _delta(7, 4, 15)],
                            fail_with=AssertionError("read again after a gap"))
        second = _FakeSocket([_snapshot(7, 1, 16), trade], fail_with=ConnectionError("closed"))
        asyncio.run(self._splice(first, second).run(max_connections=2))
        self.assertEqual([r["raw_payload"] for r in self._frames()],
                         [_snapshot(7, 1, 10), _snapshot(7, 1, 16), trade])
        self.assertEqual(self._events("socket_closed")[0]["error_type"], "SocketFault")
        self.assertIn("went from seq 1 to 3", self._events("socket_closed")[0]["error"])

    def test_each_subscription_has_its_own_sequence(self) -> None:
        frames = [_snapshot(1, 5, 10), json.dumps({"type": "trade", "sid": 2, "seq": 100,
                  "msg": {"trade_id": "t"}}), _delta(1, 6, 12)]
        socket = _FakeSocket(frames, fail_with=ConnectionError("closed"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        self.assertEqual([r["raw_payload"] for r in self._frames()], frames)

    def test_a_message_without_a_seq_falls_back_rather_than_raising(self) -> None:
        """A schema surprise should cost continuity metadata, never a frame — and
        every other venue here has contradicted its own documentation."""
        socket = _FakeSocket(
            ['{"type":"subscribed","id":1,"msg":{"channel":"orderbook_delta","sid":7}}',
             '{"type":"new_shape","msg":{"field":"unknown"}}',
             "not json at all"],
            fail_with=ConnectionError("closed"),
        )
        asyncio.run(self._splice(socket).run(max_connections=1))

        frames = [r for r in _records(self.root / "spool") if r["kind"] == "venue_frame"]
        self.assertEqual(len(frames), 3, "no frame may be dropped for being unrecognised")
        self.assertTrue(all(f["source_cursor"]["type"] == "unsequenced" for f in frames))

    def test_a_protocol_error_is_recorded_then_fails_the_connection(self) -> None:
        """A rejected subscription must not leave a live-looking empty socket.

        The message is written before the socket is given up, so Kalshi's
        explanation is on the tape next to the failure it explains.
        """
        error_frame = json.dumps(
            {
                "type": "error",
                "id": 1,
                "msg": {"code": 6, "msg": "market_tickers are invalid"},
            }
        )
        socket = _FakeSocket(
            [error_frame],
            fail_with=AssertionError("splice read again after Kalshi protocol error"),
        )
        asyncio.run(self._splice(socket).run(max_connections=1))

        rows = _records(self.root / "spool")
        frames = [row for row in rows if row["kind"] == "venue_frame"]
        self.assertEqual([row["raw_payload"] for row in frames], [error_frame])
        self.assertEqual(socket.recv_calls, 1)

        faults = [
            json.loads(row["raw_payload"])
            for row in rows
            if row["kind"] == "fault"
            and json.loads(row["raw_payload"]).get("event") == "socket_closed"
        ]
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0]["error_type"], "KalshiProtocolError")
        self.assertIn("code=6", faults[0]["error"])

    def test_a_reconnect_starts_a_new_epoch_and_sequence(self) -> None:
        first = _FakeSocket([_snapshot(1, 500, 10)], fail_with=ConnectionError("drop"))
        second = _FakeSocket([_snapshot(1, 1, 10)], fail_with=ConnectionError("drop"))
        asyncio.run(self._splice(first, second).run(max_connections=2))
        rows = self._frames()
        self.assertEqual(len(rows), 2, "the book ended, so the same one is news again")
        self.assertNotEqual(rows[0]["connection_epoch"], rows[1]["connection_epoch"])

    def test_the_connection_record_names_what_was_asked_for(self) -> None:
        socket = _FakeSocket([], fail_with=ConnectionError("closed"))
        asyncio.run(self._splice(socket).run(max_connections=1))
        opened, = self._events("connection_opened")
        self.assertTrue(opened["delivers_deltas"])
        self.assertEqual(opened["asset_ids"], [TICKER_A, TICKER_B])
        self.assertEqual(opened["key_id"], "test-key")

    def test_missing_credentials_do_not_break_construction(self) -> None:
        """`splices/run.py` builds by name, so an unconfigured Kalshi must not
        stop a configured venue from starting."""
        spool = Spool(self.root / "spool2", VENUE_KALSHI)
        splice = KalshiSplice(spool, self.targets, dotenv_path=self.root / "absent.env")
        with self.assertRaises(KalshiCredentialsError):
            splice.credentials()


class _ScriptedSocket(_FakeSocket):
    """Releases each frame once the splice has sent a given number of messages,
    so that a reply follows the command it answers."""

    def __init__(self, script) -> None:
        super().__init__([])
        self._script = list(script)

    async def recv(self):
        if self._script and len(self.sent) >= self._script[0][0]:
            return self._script.pop(0)[1]
        await asyncio.sleep(3600)

    def commands(self) -> list[tuple]:
        """`(action, sids, tickers)` for every command after the subscription."""
        return [
            (command["params"]["action"], command["params"]["sids"],
             command["params"]["market_tickers"])
            for command in map(json.loads, self.sent[1:])
        ]


class KalshiCommandTests(_KalshiSpliceCase):
    """Commands sent on a connection that is already carrying books."""

    def _run(self, *sockets, seconds: float = 0.4, during=None, **kwargs):
        async def scenario():
            splice = self._splice(*sockets, **kwargs)
            task = asyncio.ensure_future(splice.run(stop_after_seconds=seconds))
            if during is not None:
                await asyncio.sleep(0.1)
                during()
            await task
            return splice

        return asyncio.run(scenario())

    def test_a_target_change_is_made_on_the_open_connection(self) -> None:
        def change() -> None:
            write_targets(self.targets, venue="kalshi", targets=[Target(TICKER_A), Target("NEW")])

        socket = _ScriptedSocket([(1, frame) for frame in ACKNOWLEDGED])
        splice = self._run(socket, during=change, target_poll_seconds=0.02)
        self.assertEqual(splice.connections, 1)
        self.assertEqual(
            socket.commands(),
            [("add_markets", [sid], ["NEW"]) for sid in (1, 2, 3)]
            + [("delete_markets", [sid], [TICKER_B]) for sid in (1, 2, 3)],
        )
        update, = self._events("subscription_updated")
        self.assertEqual((update["added"], update["removed"]), (["NEW"], [TICKER_B]))

    def test_nothing_is_changed_before_kalshi_names_the_subscriptions(self) -> None:
        def change() -> None:
            write_targets(self.targets, venue="kalshi", targets=[Target(TICKER_A)])

        socket = _ScriptedSocket([(1, _subscribed(1))])
        self._run(socket, during=change, target_poll_seconds=0.02)
        self.assertEqual(socket.commands(), [])

    def test_a_subscription_never_acknowledged_is_replaced(self) -> None:
        first, second = _ScriptedSocket([]), _ScriptedSocket([])
        with mock.patch("splices.kalshi.splice.FIRST_BOOK_SECONDS", 0.05), \
                mock.patch("splices.common.merged.FIRST_BOOK_SECONDS", 0.06):
            splice = self._run(first, second, _ScriptedSocket([]), _ScriptedSocket([]),
                               _ScriptedSocket([]), _ScriptedSocket([]), seconds=0.2)
        self.assertGreater(splice.connections, 1)
        self.assertIn("never acknowledged", self._events("socket_closed")[0]["error"])

    def test_a_market_without_a_book_is_asked_for(self) -> None:
        socket = _ScriptedSocket([(1, _subscribed(1)), (1, _snapshot(1, 1, 10, TICKER_A))])
        with mock.patch("splices.common.merged.FIRST_BOOK_SECONDS", 0.05):
            self._run(socket)
        self.assertEqual(socket.commands(), [("get_snapshot", [1], [TICKER_B])])
        request, = self._events("books_requested")
        self.assertEqual((request["reason"], request["asset_ids"]), ("missing", [TICKER_B]))

    def test_an_old_book_is_asked_for_and_written_again(self) -> None:
        """A reader starting mid-tape needs a recent book, even of a market where
        nothing has happened since the last one."""
        socket = _ScriptedSocket([
            (1, _subscribed(1)), (1, _snapshot(1, 1, 10, TICKER_A)),
            (1, _snapshot(1, 2, 10, TICKER_B)),
            (2, _snapshot(1, 3, 10, TICKER_A)), (2, _snapshot(1, 4, 10, TICKER_B)),
        ])
        self._run(socket, seconds=0.35, snapshot_max_age_seconds=0.2, snapshot_sweep_seconds=0.05)
        self.assertEqual(socket.commands(), [("get_snapshot", [1], [TICKER_A, TICKER_B])])
        self.assertEqual(sum("orderbook_snapshot" in r["raw_payload"] for r in self._frames()), 4)

    def test_no_age_limit_means_nothing_is_asked_for(self) -> None:
        socket = _ScriptedSocket([
            (1, _subscribed(1)), (1, _snapshot(1, 1, 10, TICKER_A)),
            (1, _snapshot(1, 2, 10, TICKER_B)),
        ])
        self._run(socket, seconds=0.2, snapshot_max_age_seconds=0, snapshot_sweep_seconds=0.02)
        self.assertEqual(socket.commands(), [])

    def test_a_refused_snapshot_request_pauses_the_asking_and_nothing_else(self) -> None:
        """The connection is the expensive thing. Code 27 is the rate limit."""
        for code in (27, 11):
            with self.subTest(code):
                socket = _ScriptedSocket([
                    (1, _subscribed(1)), (2, _error(2, code, "refused")),
                    (2, _snapshot(1, 1, 10, TICKER_A)),
                ])
                with mock.patch("splices.common.merged.FIRST_BOOK_SECONDS", 0.05), \
                        mock.patch("splices.common.merged.RETRY_SECONDS", 0.05):
                    splice = self._run(socket)
                self.assertEqual(splice.connections, 1)
                self.assertEqual(len(socket.commands()), 1)
                self.assertFalse([e for e in self._events("socket_closed") if e["error"]])

    def test_an_error_nobody_can_place_ends_the_socket(self) -> None:
        """Taking it for a snapshot request's would leave a rejected subscription
        looking like a quiet market."""
        socket = _ScriptedSocket([(1, _subscribed(1)), (2, _error(99, 11, "Invalid"))])
        with mock.patch("splices.common.merged.FIRST_BOOK_SECONDS", 0.05):
            self._run(socket, _FakeSocket([]))
        self.assertEqual(self._events("socket_closed")[0]["error_type"], "KalshiProtocolError")


if __name__ == "__main__":
    unittest.main()
