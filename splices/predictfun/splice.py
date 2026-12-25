"""Authenticated market data. Keep handshake details out of lifecycle records."""

import json
import logging
import os
from contextlib import asynccontextmanager

from websockets.asyncio.client import connect

from splices.common.base import BaseSplice
from splices.common.envelope import STREAM_PUBLIC_BOOK, VENUE_PREDICTFUN, unsequenced_cursor


class PredictfunSplice(BaseSplice):
    venue = VENUE_PREDICTFUN
    record_prefix = "pf"
    frame_stream = STREAM_PUBLIC_BOOK
    delivers_deltas = False
    url = "wss://ws.predict.fun/ws"

    @asynccontextmanager
    async def open_connection(self):
        key = os.environ.get("PREDICT_FUN_KEY")
        if not key:
            raise ValueError("PREDICT_FUN_KEY required")
        # websockets debug tracing includes every handshake header.
        logger = logging.Logger("predictfun", level=logging.CRITICAL + 1)
        try:
            async with connect(self.url, additional_headers={"x-api-key": key},
                               compression="deflate", logger=logger) as socket:
                yield socket
        except Exception as error:
            raise ConnectionError(f"predict.fun socket: {type(error).__name__}") from None

    async def send_subscription(self, transport, targets):
        request_id = 0
        for asset in targets.asset_ids():
            for topic in ("predictOrderbook", "predictTradingStatus"):
                request_id += 1
                await transport.send(json.dumps({"method": "subscribe", "requestId": request_id,
                                                 "params": [f"{topic}/{asset}"]}))

    async def after_frame(self, transport, message):
        try:
            frame = json.loads(message)
        except (ValueError, RecursionError):
            return
        if isinstance(frame, dict) and frame.get("topic") == "heartbeat" and "data" in frame:
            await transport.send(json.dumps({"method": "heartbeat", "data": frame["data"]}))

    def frame_cursor(self, counter, message):
        return unsequenced_cursor(counter)
