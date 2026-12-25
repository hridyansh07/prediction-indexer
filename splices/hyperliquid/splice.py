"""One public outcome socket. Keep rolling limits across reconnects."""

import json
import time
from collections import deque

from websockets.asyncio.client import connect

from splices.common.base import BaseSplice
from splices.common.envelope import STREAM_PUBLIC_BOOK, VENUE_HYPERLIQUID, unsequenced_cursor


class HyperliquidSplice(BaseSplice):
    venue = VENUE_HYPERLIQUID
    record_prefix = "hl"
    frame_stream = STREAM_PUBLIC_BOOK
    url = "wss://api.hyperliquid.xyz/ws"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._opens = deque()
        self._sent = deque()

    @staticmethod
    def _reserve(history, count, limit):
        now = time.monotonic()
        while history and history[0] <= now - 60:
            history.popleft()
        if len(history) + count > limit:
            raise RuntimeError(f"Hyperliquid rolling limit: {limit} per minute")
        history.extend([now] * count)

    def open_connection(self):
        self._reserve(self._opens, 1, 30)
        return connect(self.url, ping_interval=None)

    async def send_subscription(self, transport, targets):
        coins = targets.asset_ids()
        if len(coins) * 4 > 1000:
            raise ValueError("Hyperliquid subscription limit: 250 coins")
        for coin in coins:
            for channel in ("l2Book", "l2", "bbo", "trades"):
                self._reserve(self._sent, 1, 2000)
                sub = {"type": channel, "c" if channel == "l2" else "coin": coin}
                await transport.send(json.dumps({"method": "subscribe", "subscription": sub}))

    async def send_heartbeat(self, transport):
        self._reserve(self._sent, 1, 2000)
        await transport.send('{"method":"ping"}')

    def frame_cursor(self, counter, message):
        return unsequenced_cursor(counter)
