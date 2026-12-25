"""One public outcome socket. Keep rolling limits across reconnects."""

import json
import time
from collections import deque

from splices.common.base import BaseSplice
from splices.common.envelope import STREAM_PUBLIC_BOOK, STREAM_PUBLIC_TRADE, VENUE_HYPERLIQUID, unsequenced_cursor


class HyperliquidSplice(BaseSplice):
    venue = VENUE_HYPERLIQUID
    record_prefix = "hl"
    frame_stream = STREAM_PUBLIC_BOOK
    url = "wss://api.hyperliquid.xyz/ws"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._opens = deque()
        self._sent = deque()
        self._history_pending = set()
        self._acknowledged = {}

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
        return self.connect_websocket(self.url, ping_interval=None)

    async def send_subscription(self, transport, targets):
        coins = targets.asset_ids()
        if len(coins) * 4 > 1000:
            raise ValueError("Hyperliquid subscription limit: 250 coins")
        self._history_pending = set(coins)
        self._acknowledged.clear()
        for coin in coins:
            for channel in ("l2Book", "l2", "bbo", "trades"):
                self._reserve(self._sent, 1, 2000)
                sub = {"type": channel, "c" if channel == "l2" else "coin": coin}
                await transport.send(json.dumps({"method": "subscribe", "subscription": sub}))

    def stream_for(self, message):
        # The first delivery per subscription is history, even if empty.
        # An empty array has no coin; use the trades acknowledgement order.
        try:
            frame = json.loads(message)
            data = frame["data"]
            if frame["channel"] == "subscriptionResponse":
                sub = data["subscription"]
                if data["method"] == "subscribe" and sub["type"] == "trades" and sub["coin"] in self._history_pending:
                    self._acknowledged[sub["coin"]] = None
            elif frame["channel"] == "trades" and isinstance(data, list):
                coin = data[0]["coin"] if data else next(iter(self._acknowledged), None)
                if not data and coin is None and len(self._history_pending) == 1:
                    coin = next(iter(self._history_pending))
                if coin in self._history_pending:
                    self._history_pending.remove(coin)
                    self._acknowledged.pop(coin, None)
                elif coin is not None:
                    return STREAM_PUBLIC_TRADE
        except (ValueError, TypeError, KeyError, RecursionError):
            pass  # Unrecognized deliveries still go to tape verbatim.
        return STREAM_PUBLIC_BOOK

    async def send_heartbeat(self, transport):
        self._reserve(self._sent, 1, 2000)
        await transport.send('{"method":"ping"}')

    def frame_cursor(self, counter, message):
        return unsequenced_cursor(counter)
