"""The Polymarket market-channel splice.

**The wire is flat snake_case**, not the wrapped camelCase the reference
describes. Live frames carry `event_type`, `price_changes`, `asset_id`. A splice
that normalised against the documentation would have written nulls into every
field, which is the whole case for capturing verbatim.

**One lane, several sockets.** `splices/common/merged.py` owns the loop. What is
Polymarket's here is how two sockets' messages are matched, checked against the
live feed on 2026-12-24 (54,378 changes seen by both sockets, all identical, and
no hole left after merging):

- Every `book` and every entry of a `price_change` carries `epoch` and `seq`. `seq`
  is dense per asset, so a skipped one proves a loss. `epoch` names the publisher's
  run, and `seq` only compares within it.
- A market's two outcomes are separate assets, and one frame holds entries for
  both, so copies are told apart **entry by entry**. A frame that is all new is
  written verbatim. In the rare frame that is partly a copy, only the repeated
  entries are cut out and the text of the others is kept exactly: writing an old
  level after a newer one would corrupt the book.
- `last_trade_price` and the rest carry no position and are matched on content.

Markets are added and removed on the open connection. To get one asset's book
again a socket unsubscribes from it and subscribes, so that is done only while
another socket has it.

**A subscription goes out in chunks.** Probed on 2026-12-19 against real token
ids: one `market` frame of 700 assets got a `book` snapshot for 99.6% of them;
one frame of 800, 900, 1,000 or 2,000 got snapshots for under 1%, with no error
and the socket left open. The same socket served 4,000 assets at 99.6% when they
arrived as 250-asset `subscribe` operations about a second apart. The limit is
per message, not per socket, and exceeding it fails silently, so no message here
carries more than `SUBSCRIBE_CHUNK_ASSETS`. The pause between chunks, jittered
so splices restarted together do not burst in step, also spreads the snapshot
burst that answers each one.
"""

from __future__ import annotations

import json
import random
import re
import time
from typing import Any

from splices.common.base import CLOSE_TIMEOUT_SECONDS, BackoffPolicy, Transport
from splices.common.envelope import STREAM_PUBLIC_BOOK, VENUE_POLYMARKET
from splices.common.merge import Change, Repeats
from splices.common.merged import MergedSplice, Socket
from targeter.targets import TargetSet

__all__ = ["BackoffPolicy", "PolymarketSplice", "MARKET_CHANNEL_URL"]

MARKET_CHANNEL_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

#: Polymarket closes an idle market connection. The server accepts a bare `PING`
#: text frame and answers `PONG`, which arrives as an ordinary message and is
#: recorded like any other — a heartbeat is evidence the socket was alive at a
#: known instant, which is exactly what separates a quiet market from a dead
#: connection when a coverage report is read months later.
APPLICATION_PING_TEXT = "PING"
APPLICATION_PING_SECONDS = 10.0

#: Assets per subscribe message: a third of the smallest observed failure (800).
SUBSCRIBE_CHUNK_ASSETS = 250
#: Mean pause between subscribe messages, and its +/- jitter fraction.
SUBSCRIBE_GAP_SECONDS = 1.0
SUBSCRIBE_GAP_JITTER = 0.25

#: How long an update without a position is remembered. Copies arrive within a
#: second or so.
CONTENT_MEMORY_SECONDS = 120.0

_DECODER = json.JSONDecoder()
_CHANGES = re.compile(r'"price_changes"\s*:\s*\[')
_SPACE = re.compile(r"[ \t\r\n]*")


def _elements(text: str, opening: int) -> tuple[list[str], int]:
    """The exact text of each element of the array opening at `opening`, and its end."""
    elements = []
    position = _SPACE.match(text, opening + 1).end()
    while text[position] != "]":
        _, end = _DECODER.raw_decode(text, position)
        elements.append(text[position:end])
        position = _SPACE.match(text, end).end()
        if text[position] == ",":
            position = _SPACE.match(text, position + 1).end()
    return elements, position


class PolymarketSocket(Socket):
    def __init__(self, index: int, now: float) -> None:
        super().__init__(index, now)
        #: Messages still to send, in order. See the module note on chunks.
        self.outbox: list[str] = []
        self.next_send_at = now


class PolymarketSplice(MergedSplice):
    venue = VENUE_POLYMARKET
    record_prefix = "pm"
    frame_stream = STREAM_PUBLIC_BOOK
    delivers_deltas = True
    refresh_interrupts_book = True
    refresh_limit = 100

    def __init__(
        self,
        *args: Any,
        url: str = MARKET_CHANNEL_URL,
        connect_factory: Any = None,
        subscribe_chunk_assets: int = SUBSCRIBE_CHUNK_ASSETS,
        subscribe_gap_seconds: float = SUBSCRIBE_GAP_SECONDS,
        subscribe_gap_jitter: float = SUBSCRIBE_GAP_JITTER,
        rng: random.Random | None = None,
        **kwargs: Any,
    ) -> None:
        kwargs.setdefault("heartbeat_seconds", APPLICATION_PING_SECONDS)
        super().__init__(*args, **kwargs)
        if not isinstance(subscribe_chunk_assets, int) or subscribe_chunk_assets < 1:
            raise ValueError("subscribe_chunk_assets must be a positive integer")
        if subscribe_gap_seconds < 0 or not 0 <= subscribe_gap_jitter < 1:
            raise ValueError("subscribe gap must be non-negative and jitter in [0, 1)")
        self.url = url
        self._connect_factory = connect_factory
        self.subscribe_chunk_assets = subscribe_chunk_assets
        self.subscribe_gap_seconds = float(subscribe_gap_seconds)
        self.subscribe_gap_jitter = float(subscribe_gap_jitter)
        self._rng = rng or random.Random()
        self._contents = Repeats(self.sockets, seconds=CONTENT_MEMORY_SECONDS)

    def open_connection(self) -> Any:
        if self._connect_factory is not None:
            return self._connect_factory(self.url)
        from websockets.asyncio.client import connect

        # `ping_interval=None` disables the library's protocol-level ping so the
        # application PING is the only liveness mechanism. Two independent
        # keepalives make a silent socket ambiguous: the protocol pong would keep
        # the connection nominally healthy while the venue had stopped sending us
        # anything at all.
        return connect(
            self.url, ping_interval=None, max_size=None, open_timeout=20,
            close_timeout=CLOSE_TIMEOUT_SECONDS,
        )

    # -- subscription ------------------------------------------------------

    def new_socket(self, index: int, now: float) -> PolymarketSocket:
        return PolymarketSocket(index, now)

    def _chunks(self, assets: list[str]) -> list[list[str]]:
        size = self.subscribe_chunk_assets
        return [assets[start:start + size] for start in range(0, len(assets), size)]

    def _queue(self, socket: PolymarketSocket, assets: list[str], operation: str) -> None:
        socket.outbox.extend(
            json.dumps({"assets_ids": chunk, "operation": operation})
            for chunk in self._chunks(assets)
        )

    async def subscribe(
        self, transport: Transport, socket: PolymarketSocket, assets: list[str]
    ) -> None:
        first, *others = self._chunks(assets) or [[]]
        await transport.send(json.dumps({"assets_ids": first, "type": "market"}))
        for chunk in others:
            self._queue(socket, chunk, "subscribe")
        socket.next_send_at = time.monotonic() + self._gap()

    async def change_subscription(
        self, transport: Transport, socket: PolymarketSocket, added: list[str], removed: list[str]
    ) -> bool:
        self._queue(socket, removed, "unsubscribe")
        self._queue(socket, added, "subscribe")
        await self.flush(transport, socket, time.monotonic())
        return True

    async def request_books(
        self, transport: Transport, socket: PolymarketSocket, assets: list[str]
    ) -> bool:
        self._queue(socket, assets, "unsubscribe")
        self._queue(socket, assets, "subscribe")
        await self.flush(transport, socket, time.monotonic())
        return True

    async def flush(self, transport: Transport, socket: PolymarketSocket, now: float) -> None:
        """Sends what is due. Only a subscribe is answered with books, so only
        subscribes are spread out."""
        while socket.outbox and now >= socket.next_send_at:
            message = socket.outbox.pop(0)
            if not message.endswith('"unsubscribe"}'):
                socket.next_send_at = now + self._gap()
            await transport.send(message)

    def subscription_complete(self, socket: PolymarketSocket) -> bool:
        return not socket.outbox

    def _gap(self) -> float:
        spread = self.subscribe_gap_jitter
        return self.subscribe_gap_seconds * (1 - spread + 2 * spread * self._rng.random())

    async def send_heartbeat(self, transport: Transport) -> None:
        await transport.send(APPLICATION_PING_TEXT)

    # -- merging -----------------------------------------------------------

    def merge_frame(self, socket: Socket, text: str) -> tuple[str, str] | None:
        # `PONG` and anything else that is not JSON answers this socket alone.
        if not text.startswith(("{", "[")):
            return self.frame_stream, text
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return self.frame_stream, text
        if isinstance(payload, dict):
            kept = self._event(socket, payload, text)
            return (self.frame_stream, kept) if kept is not None else None
        events, _ = _elements(text, 0)
        kept = [self._event(socket, event, part) for event, part in zip(payload, events)]
        if kept == events:
            return self.frame_stream, text
        kept = [part for part in kept if part is not None]
        if not kept:
            return None
        socket.counts["trimmed"] += 1
        return self.frame_stream, f"[{','.join(kept)}]"

    def _event(self, socket: Socket, event: Any, text: str) -> str | None:
        """The part of one event to write: all of it, some of it, or nothing."""
        kind = event.get("event_type") if isinstance(event, dict) else None
        if kind == "price_change" and isinstance(event.get("price_changes"), list):
            return self._changes(socket, event["price_changes"], text)
        if kind == "book" and isinstance(event.get("asset_id"), str):
            self.heard_data(socket)
            asset = event["asset_id"]
            if asset not in self._wanted:
                socket.counts[Change.EARLY.value] += 1
                return None
            number, run = _position(event)
            return text if self.take_snapshot(socket, asset, number, run) else None
        key = json.dumps(event, sort_keys=True)
        if self._contents.first(socket.index, key, socket.last_frame_at):
            return text
        socket.counts[Change.REPEAT.value] += 1
        return None

    def _changes(self, socket: Socket, entries: list[Any], text: str) -> str | None:
        self.heard_data(socket)
        verdicts: list[bool | None] = []
        decided: dict[tuple[str, Any, Any], bool] = {}
        for entry in entries:
            asset = entry.get("asset_id") if isinstance(entry, dict) else None
            if not isinstance(asset, str):
                verdicts.append(True)
            elif asset not in self._wanted:
                # The other outcome of a market of which only one is a target.
                verdicts.append(None)
            else:
                number, run = _position(entry)
                key = (asset, run, number)
                if number is None or key not in decided:
                    # Entries at one position are one update and are kept together.
                    decided[key] = self.take_change(socket, asset, number, run)
                verdicts.append(decided[key])
        if True not in verdicts:
            if False not in verdicts:
                socket.counts[Change.EARLY.value] += 1
            return None
        if False not in verdicts:
            return text
        socket.counts["trimmed"] += 1
        opening = _CHANGES.search(text).end() - 1
        parts, end = _elements(text, opening)
        kept = ",".join(part for part, verdict in zip(parts, verdicts) if verdict is not False)
        return f"{text[:opening + 1]}{kept}{text[end:]}"

    def connection_detail(self, targets: TargetSet) -> dict[str, Any]:
        return {"url": self.url}


def _position(item: dict[str, Any]) -> tuple[int | None, str | None]:
    """`seq` and `epoch`, or neither unless both are usable."""
    number, run = item.get("seq"), item.get("epoch")
    if type(number) is int and number >= 0 and isinstance(run, str):
        return number, run
    return None, None
