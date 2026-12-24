"""The Kalshi splice.

Runs the moment `KALSHI_API_KEY_ID` and a private key are configured. See
`splices/kalshi/auth.py` for exactly what to set.

**One lane, several sockets.** `splices/common/merged.py` owns the loop. What is
Kalshi's here is how two sockets' messages are matched, checked against the live
feed on 2026-12-24 (two merged sockets against an untouched third: 89,685 book
states, all identical):

- `orderbook_snapshot` and `orderbook_delta` carry `clock`, the exchange clock. It
  is the same on every connection. Several deltas may share one, and every
  connection sends those in the same order, so a delta's position is its clock and
  its place within that clock. A snapshot holds every change at or below its own.
  Clocks skip values, and only compare within one market.
- `seq` counts one subscription's messages on one connection. It cannot match two
  sockets, but it is dense, so it is what proves that *this* socket missed
  something. A socket with a gap is replaced.
- `trade` carries `trade_id`.
- `ticker` is a summary each connection is sent on its own schedule (about one in
  ten had no exact copy), so it is taken from one socket.

This holds for real-time subscriptions only. With `update_interval_ms` set, one
clock can carry different net changes on different connections.

Markets are added and removed with `update_subscription` on the open connection,
which leaves every other book undisturbed.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from splices.common.base import CLOSE_TIMEOUT_SECONDS, Transport
from splices.common.envelope import (
    STREAM_PUBLIC_BOOK,
    STREAM_PUBLIC_QUOTE,
    STREAM_PUBLIC_TRADE,
    VENUE_KALSHI,
)
from splices.common.merge import Change, Repeats
from splices.common.merged import (
    FIRST_BOOK_SECONDS,
    RETRY_SECONDS,
    MergedSplice,
    Socket,
    SocketFault,
)
from splices.kalshi.auth import (
    WEBSOCKET_SIGNING_PATH,
    KalshiCredentials,
    KalshiCredentialsError,
    load_credentials,
)
from targeter.targets import TargetSet

__all__ = [
    "KalshiProtocolError",
    "KalshiSplice",
    "WEBSOCKET_URL",
    "DEMO_WEBSOCKET_URL",
    "get_snapshot_command",
]

WEBSOCKET_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
DEMO_WEBSOCKET_URL = "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"

#: `orderbook_delta` carries the book. `trade` and `ticker` are public and cost
#: nothing extra on a connection we are already paying to authenticate, and both
#: answer questions the book alone cannot — what actually executed, and at what
#: size.
DEFAULT_CHANNELS = ("orderbook_delta", "trade", "ticker")

#: Kalshi defaults this to false. Without an initial snapshot a delta stream
#: describes mutations to a book we never received, which is unusable — so it is
#: sent explicitly rather than relied on.
SEND_INITIAL_SNAPSHOT = True

#: The channel whose subscription carries the book, and therefore the only `sid`
#: a snapshot request may address. One `subscribe` produces three — book, trade, ticker —
#: and a snapshot request aimed at the wrong one is a well-formed command about
#: the wrong subscription, which the venue would answer.
BOOK_CHANNEL = "orderbook_delta"

#: Bounds between snapshot requests on one socket after Kalshi has refused one.
MAX_REQUEST_PAUSE_SECONDS = 960.0

#: How long a trade is remembered. Copies arrive within a second or so.
TRADE_MEMORY_SECONDS = 600.0


def get_snapshot_command(command_id: int, sid: int, market_tickers: list[str]) -> str:
    """The `update_subscription` that asks for snapshots without changing anything.

    Module level, and public, so any live gate sends the exact bytes capture
    will send. A gate that proved a *copy* of this command works would have
    proved nothing about the command that actually reaches production.

    `action: get_snapshot` returns an `orderbook_snapshot` for the named markets
    and does not modify the subscription, so no new `sid` appears and the single
    dense `seq` this venue is worth the auth for stays single and dense.
    """
    return _update_command(command_id, sid, market_tickers, "get_snapshot")


def _update_command(command_id: int, sid: int, market_tickers: list[str], action: str) -> str:
    return json.dumps(
        {
            "id": command_id,
            "cmd": "update_subscription",
            "params": {
                "sids": [sid],
                "market_tickers": list(market_tickers),
                "action": action,
            },
        }
    )


class KalshiProtocolError(RuntimeError):
    """A server-declared WebSocket error that requires a fresh connection."""


class KalshiSocket(Socket):
    def __init__(self, index: int, now: float) -> None:
        super().__init__(index, now)
        #: channel -> the subscription id Kalshi gave it on this connection
        self.sids: dict[str, int] = {}
        #: subscription id -> its last `seq`
        self.sequence: dict[int, int] = {}
        self.snapshot_commands: set[int] = set()
        self.request_pause = 0.0
        self.no_requests_before = now


class KalshiSplice(MergedSplice):
    venue = VENUE_KALSHI
    record_prefix = "kx"
    frame_stream = STREAM_PUBLIC_BOOK
    delivers_deltas = True
    dense_positions = False

    #: Each channel numbers itself, and a trade is not a book, so each has its own
    #: stream. An unrecognised type stays on the book stream and is still recorded.
    STREAM_BY_TYPE = {
        "orderbook_snapshot": STREAM_PUBLIC_BOOK,
        "orderbook_delta": STREAM_PUBLIC_BOOK,
        "trade": STREAM_PUBLIC_TRADE,
        "ticker": STREAM_PUBLIC_QUOTE,
    }

    def __init__(
        self,
        *args: Any,
        url: str = WEBSOCKET_URL,
        channels: tuple[str, ...] = DEFAULT_CHANNELS,
        credentials: KalshiCredentials | None = None,
        dotenv_path: Path | None = None,
        connect_factory: Any = None,
        **kwargs: Any,
    ) -> None:
        # Kalshi's own protocol ping keeps the socket alive, so an application
        # heartbeat would be a third liveness mechanism with nothing to add.
        kwargs.setdefault("heartbeat_seconds", 0.0)
        super().__init__(*args, **kwargs)
        self.url = url
        self.channels = tuple(channels)
        self.dotenv_path = dotenv_path
        self._credentials = credentials
        self._connect_factory = connect_factory
        self._command_id = 0
        self._trades = Repeats(self.sockets, seconds=TRADE_MEMORY_SECONDS)

    # -- credentials -------------------------------------------------------

    def credentials(self) -> KalshiCredentials:
        """Loaded once, lazily, so constructing the splice never needs a key.

        `splices/run.py` builds every venue's splice by name, and a constructor
        that demanded credentials would make an unconfigured Kalshi break the
        `--help` output for the venues that are configured.
        """
        if self._credentials is None:
            self._credentials = load_credentials(dotenv_path=self.dotenv_path)
        return self._credentials

    def open_connection(self) -> Any:
        if self._connect_factory is not None:
            return self._connect_factory(self.url)
        from websockets.asyncio.client import connect

        headers = self.credentials().signature_headers("GET", WEBSOCKET_SIGNING_PATH)
        # The handshake itself is signed, and the signature covers a timestamp, so
        # the headers are built per connection attempt rather than once. A
        # long-backed-off reconnect reusing a stale timestamp is exactly the case
        # that would fail intermittently and look like a network problem.
        return connect(
            self.url,
            additional_headers=headers,
            ping_interval=10,
            ping_timeout=20,
            max_size=None,
            open_timeout=20,
            close_timeout=CLOSE_TIMEOUT_SECONDS,
        )

    # -- commands ----------------------------------------------------------

    def new_socket(self, index: int, now: float) -> KalshiSocket:
        return KalshiSocket(index, now)

    def next_command_id(self) -> int:
        """The next `id` to put on a command, unique for this splice's lifetime.

        Never reset, so an `error` reply is always attributed to the command that
        caused it, whichever socket or connection it was sent on.
        """
        self._command_id += 1
        return self._command_id

    async def subscribe(self, transport: Transport, socket: Socket, assets: list[str]) -> None:
        """One subscription covering every target, not one per market.

        `seq` counts a subscription, so one subscription gives one dense sequence
        in which a missed message for any market shows.
        """
        await transport.send(
            json.dumps(
                {
                    "id": self.next_command_id(),
                    "cmd": "subscribe",
                    "params": {
                        "channels": list(self.channels),
                        "market_tickers": assets,
                        "send_initial_snapshot": SEND_INITIAL_SNAPSHOT,
                    },
                }
            )
        )

    async def change_subscription(
        self, transport: Transport, socket: KalshiSocket, added: list[str], removed: list[str]
    ) -> bool:
        if any(channel not in socket.sids for channel in self.channels):
            self._require_acknowledgement(socket)
            return False
        for action, tickers in (("add_markets", added), ("delete_markets", removed)):
            for channel in self.channels if tickers else ():
                await transport.send(
                    _update_command(
                        self.next_command_id(), socket.sids[channel], tickers, action
                    )
                )
        return True

    def _require_acknowledgement(self, socket: KalshiSocket) -> None:
        """A subscription never acknowledged cannot be changed or asked about."""
        if time.monotonic() - socket.opened_at > FIRST_BOOK_SECONDS:
            raise SocketFault("Kalshi never acknowledged the subscription")

    async def request_books(
        self, transport: Transport, socket: KalshiSocket, assets: list[str]
    ) -> bool:
        sid = socket.sids.get(BOOK_CHANNEL)
        if sid is None:
            self._require_acknowledgement(socket)
            return False
        if time.monotonic() < socket.no_requests_before:
            return False
        command_id = self.next_command_id()
        # Claimed before it goes out: an error reply is attributed by this id, and
        # one read as a rejected subscription would cost a working connection.
        socket.snapshot_commands.add(command_id)
        await transport.send(get_snapshot_command(command_id, sid, assets))
        return True

    # -- merging -----------------------------------------------------------

    def merge_frame(self, socket: KalshiSocket, text: str) -> tuple[str, str] | None:
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return self.frame_stream, text
        if not isinstance(payload, dict):
            # Never seen from Kalshi. A batch could not be matched against another
            # socket's, so one socket's is taken whole.
            return (self.frame_stream, text) if self.lead(socket) else None

        kind = payload.get("type")
        stream = self.STREAM_BY_TYPE.get(str(kind), self.frame_stream)
        message = payload.get("msg")
        intact = self._in_sequence(socket, payload)

        if kind in ("orderbook_delta", "orderbook_snapshot"):
            ticker = message.get("market_ticker") if isinstance(message, dict) else None
            if not isinstance(ticker, str) or not ticker:
                return stream, text
            self.heard_data(socket)
            if not intact:
                # The book this change belongs to is missing something. Whatever it
                # says, a socket without a gap will say too.
                return None
            if ticker not in self._wanted:
                socket.counts[Change.EARLY.value] += 1
                return None
            clock = message.get("clock")
            number = clock if type(clock) is int and clock >= 0 else None
            take = self.take_change if kind == "orderbook_delta" else self.take_snapshot
            return (stream, text) if take(socket, ticker, number) else None

        if kind == "trade":
            self.heard_data(socket)
            trade = message.get("trade_id") if isinstance(message, dict) else None
            if self._trades.first(socket.index, trade or text, socket.last_frame_at):
                return stream, text
        elif kind == "ticker":
            self.heard_data(socket)
            if self.lead(socket):
                return stream, text
        else:
            # Replies to this socket's own commands. No other socket has a copy.
            if kind == "subscribed":
                self._note_subscription(socket, message)
            elif kind == "error":
                self._note_error(socket, payload)
            return stream, text
        socket.counts[Change.REPEAT.value] += 1
        return None

    def _in_sequence(self, socket: KalshiSocket, payload: dict[str, Any]) -> bool:
        """Whether this message directly follows the last one on its subscription."""
        sid, seq = payload.get("sid"), payload.get("seq")
        if type(sid) is not int or type(seq) is not int:
            return True
        previous = socket.sequence.get(sid)
        socket.sequence[sid] = seq
        if previous is None or seq == previous + 1:
            return True
        socket.counts[Change.HOLE.value] += 1
        socket.fault = SocketFault(f"sid {sid} went from seq {previous} to {seq}")
        return False

    def _note_subscription(self, socket: KalshiSocket, message: Any) -> None:
        if isinstance(message, dict) and type(message.get("sid")) is int:
            socket.sids[str(message.get("channel"))] = message["sid"]

    def _note_error(self, socket: KalshiSocket, payload: dict[str, Any]) -> None:
        """A refused snapshot request costs a pause. Anything else ends the socket.

        Kalshi can keep a connection open after refusing a subscription, and one
        that looks alive but was never subscribed is worse than none. Attribution
        is by the echoed command id alone.
        """
        nested = payload.get("msg")
        if isinstance(nested, dict):
            code = nested.get("code", payload.get("code"))
            reason = nested.get("msg") or nested.get("message")
        else:
            code = payload.get("code")
            reason = nested or payload.get("message")

        command_id = payload.get("id")
        if type(command_id) is int and command_id in socket.snapshot_commands:
            socket.request_pause = min(
                max(2 * socket.request_pause, RETRY_SECONDS), MAX_REQUEST_PAUSE_SECONDS
            )
            socket.no_requests_before = time.monotonic() + socket.request_pause
            return
        detail = "Kalshi WebSocket protocol error"
        if code is not None:
            detail += f" code={code}"
        if reason:
            detail += f": {str(reason)[:300]}"
        socket.fault = KalshiProtocolError(detail)

    def connection_detail(self, targets: TargetSet) -> dict[str, Any]:
        detail: dict[str, Any] = {
            "url": self.url,
            "channels": list(self.channels),
            "send_initial_snapshot": SEND_INITIAL_SNAPSHOT,
            "verified_against_live_socket": True,
            # How recent a book a reader can count on finding, stated on the tape
            # so it need not be inferred from a deployment file.
            "snapshot_sweep_seconds": self.snapshot_sweep_seconds,
            "snapshot_max_age_seconds": self.snapshot_max_age_seconds,
            "snapshot_request_cooldown_seconds": RETRY_SECONDS,
        }
        try:
            detail["key_id"] = self.credentials().key_id
        except KalshiCredentialsError:
            detail["key_id"] = None
        return detail
