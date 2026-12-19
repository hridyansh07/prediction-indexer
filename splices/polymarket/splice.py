"""The Polymarket market-channel splice.

Verified against the live socket on 2026-07-28: 20 crypto assets for 45 seconds
produced 3,823 frames — 3,707 `price_change`, 94 `book`, 37 `last_trade_price`,
4 `PONG`.

Two things that run showed which the published documentation does not:

1. **The wire is flat snake_case**, not the wrapped camelCase the docs describe.
   Live frames carry `event_type`, `price_changes`, `asset_id`, `best_bid`,
   `best_ask`; the reference says `{topic, type, payload:{priceChanges}}`. A
   splice that normalised against the documentation would have written nulls into
   every field, and nobody would have found out for weeks. This is the whole case
   for capturing verbatim, and it surfaced on the first run.

2. **Every `price_change` entry carries a `hash`** — 7,414 of 7,414, none null.
   There is still no sequence number anywhere in the feed, so ordering is ours
   alone, but the hash means venue-side gap detection by book checksum is
   available to the analysis layer.

The one thing this splice decides is what a *delivery* is, and the answer is one
socket message, verbatim. Polymarket batches several events into a single frame;
splitting them would interpret a schema we are deliberately not interpreting yet,
and the frame boundary cannot be recovered once it is gone.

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
import time
from typing import Any

from splices.common.base import BackoffPolicy, BaseSplice, Transport
from splices.common.envelope import STREAM_PUBLIC_BOOK, VENUE_POLYMARKET, unsequenced_cursor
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


class PolymarketSplice(BaseSplice):
    venue = VENUE_POLYMARKET
    record_prefix = "pm"
    frame_stream = STREAM_PUBLIC_BOOK
    delivers_deltas = True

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
        self._pending_chunks: list[list[str]] = []
        self._next_chunk_at = 0.0

    def open_connection(self) -> Any:
        if self._connect_factory is not None:
            return self._connect_factory(self.url)
        from websockets.asyncio.client import connect

        # `ping_interval=None` disables the library's protocol-level ping so the
        # application PING is the only liveness mechanism. Two independent
        # keepalives make a silent socket ambiguous: the protocol pong would keep
        # the connection nominally healthy while the venue had stopped sending us
        # anything at all.
        return connect(self.url, ping_interval=None, max_size=None, open_timeout=20)

    async def send_subscription(self, transport: Transport, targets: TargetSet) -> None:
        assets = list(targets.asset_ids())
        size = self.subscribe_chunk_assets
        chunks = [assets[start:start + size] for start in range(0, len(assets), size)] or [[]]
        # Reset before sending: a reconnect starts its subscription from scratch.
        self._pending_chunks = chunks[1:]
        self._next_chunk_at = time.monotonic() + self._gap()
        await transport.send(json.dumps({"assets_ids": chunks[0], "type": "market"}))

    def subscription_pending(self) -> bool:
        return bool(self._pending_chunks)

    async def continue_subscription(self, transport: Transport, now: float) -> None:
        if not self._pending_chunks or now < self._next_chunk_at:
            return
        chunk = self._pending_chunks.pop(0)
        self._next_chunk_at = now + self._gap()
        await transport.send(json.dumps({"assets_ids": chunk, "operation": "subscribe"}))

    def _gap(self) -> float:
        spread = self.subscribe_gap_jitter
        return self.subscribe_gap_seconds * (1 - spread + 2 * spread * self._rng.random())

    async def send_heartbeat(self, transport: Transport) -> None:
        await transport.send(APPLICATION_PING_TEXT)

    def frame_cursor(self, counter: int, message: str) -> dict[str, Any]:
        """Polymarket publishes no sequence, so our own count is the only cursor.

        Labelled `unsequenced` rather than left null, so the tape distinguishes
        "this venue numbers nothing" from "no cursor was available for this
        record" — and a venue that never offered continuity is never silently
        pooled with one that did.
        """
        return unsequenced_cursor(counter)

    def connection_detail(self, targets: TargetSet) -> dict[str, Any]:
        return {"url": self.url}
