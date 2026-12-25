"""When the machine received a message, before this process got round to it.

`visible_ns` is read after the event loop has woken, TLS has decrypted, the WebSocket
frame is parsed and the merge lock is held. On a busy box that is where the delay is.
Linux can say when the bytes arrived instead, on two clocks:

    hardware_ns   the network card's own clock, when the card stamps received packets
    kernel_ns     the system clock, when the kernel took the packet from the card

Whatever the machine offers is recorded, and nothing here can stop capture: without
Linux, or when the kernel refuses, connections are opened exactly as before. Stamping
in the card is switched on by the host (`docs/DEPLOYMENT.md`, Packet timestamps).

**What a stamp belongs to.** TCP is a stream, so the kernel answers per read, with the
time of the last packet that read took data from. A message gets the stamp of the read
that completed it. Messages completed by one read share a stamp, so an early one among
them may in truth have arrived a little before it.

Stamping starts a few milliseconds after the machine's first socket asks for it, so the
very first reads can be without. They are recorded as any message without a stamp is.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import socket
import struct
import sys
import urllib.request
from collections import deque
from typing import Any, NamedTuple

LOGGER = logging.getLogger(__name__)

#: `SO_TIMESTAMPING` and the control message it answers with share a number, and
#: Python names neither. `asm-generic/socket.h`, so x86-64 and arm64 alike.
SO_TIMESTAMPING = 37
#: Receive stamps from the card and the kernel, and report both.
#: RX_HARDWARE | RX_SOFTWARE | SOFTWARE | RAW_HARDWARE, `linux/net_tstamp.h`.
FLAGS = 1 << 2 | 1 << 3 | 1 << 4 | 1 << 6
#: `struct scm_timestamping`: kernel time, an unused one, the card's time.
STAMPS = struct.Struct("@6q")
CONTROL_BYTES = 256


class Arrival(NamedTuple):
    hardware_ns: int | None
    kernel_ns: int | None


def read_stamps(control: list[tuple[int, int, bytes]]) -> Arrival | None:
    """The stamps among one read's control messages, or None if it had none."""
    for level, kind, data in control:
        if (level, kind) == (socket.SOL_SOCKET, SO_TIMESTAMPING) and len(data) >= STAMPS.size:
            kernel_s, kernel_n, _, _, card_s, card_n = STAMPS.unpack_from(data)
            kernel = kernel_s * 1_000_000_000 + kernel_n
            card = card_s * 1_000_000_000 + card_n
            # Zero means not stamped. A card's clock can also be unset and negative.
            if kernel > 0 or card > 0:
                return Arrival(card if card > 0 else None, kernel if kernel > 0 else None)
    return None


class StampedSocket(socket.socket):
    """A socket that remembers when the data of its latest read arrived."""

    arrival: Arrival | None = None

    def recv(self, size: int, flags: int = 0) -> bytes:
        data, control, _, _ = self.recvmsg(size, CONTROL_BYTES, flags)
        self.arrival = read_stamps(control)
        return data

    def recv_into(self, buffer: Any, size: int = 0, flags: int = 0) -> int:
        target = memoryview(buffer)[:size] if size else buffer
        count, control, _, _ = self.recvmsg_into([target], CONTROL_BYTES, flags)
        self.arrival = read_stamps(control)
        return count


def stamping_socket(family: int, kind: int, protocol: int) -> StampedSocket | None:
    """A socket whose reads are stamped, or None where that is not to be had."""
    made = StampedSocket(family, kind, protocol)
    try:
        made.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPING, FLAGS)
    except OSError as error:
        made.close()
        LOGGER.warning("no packet timestamps: the kernel refused them: %s", error)
        return None
    made.setblocking(False)
    return made


async def dial(host: str, port: int) -> StampedSocket | None:
    """Connect to the first address that answers, as `loop.create_connection` does."""
    loop = asyncio.get_running_loop()
    addresses = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    failure: OSError | None = None
    for family, kind, protocol, _, address in addresses:
        made = stamping_socket(family, kind, protocol)
        if made is None:
            return None
        try:
            await loop.sock_connect(made, address)
            return made
        except OSError as error:
            made.close()
            failure = error
        except BaseException:
            made.close()
            raise
    raise failure or OSError(f"no address for {host}")


@functools.cache
def stamped_connection() -> type:
    """`websockets`' client connection, keeping each message's stamp beside it.

    Built on first use because the library is imported only by the feeds that use it.
    """
    from websockets.asyncio.client import ClientConnection
    from websockets.frames import DATA_OPCODES, Frame

    class StampedConnection(ClientConnection):
        #: Of the message `recv` returned last.
        arrival: Arrival | None = None

        def __init__(self, *args: Any, source: StampedSocket, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._source = source
            #: One per message received and not yet returned, in the same order.
            self._arrivals: deque[Arrival | None] = deque()

        def process_event(self, event: Any) -> None:
            super().process_event(event)
            if isinstance(event, Frame) and event.opcode in DATA_OPCODES and event.fin:
                self._arrivals.append(self._source.arrival)

        async def recv(self, decode: bool | None = None) -> Any:
            message = await super().recv(decode)
            self.arrival = self._arrivals.popleft() if self._arrivals else None
            return message

    return StampedConnection


class StampedWebSocket:
    """`websockets.connect`, over a socket whose reads are stamped."""

    def __init__(self, url: str, options: dict[str, Any]) -> None:
        self.url = url
        self.options = options
        self._connect: Any = None

    async def __aenter__(self) -> Any:
        from websockets.asyncio.client import connect
        from websockets.uri import parse_uri

        target = parse_uri(self.url)
        async with asyncio.timeout(self.options.get("open_timeout")):
            source = await dial(target.host, target.port)
        if source is None:
            self._connect = connect(self.url, **self.options)
            return await self._connect.__aenter__()
        try:
            self._connect = connect(
                self.url,
                sock=source,
                create_connection=functools.partial(stamped_connection(), source=source),
                **self.options,
            )
            return await self._connect.__aenter__()
        except ValueError as error:
            # A redirect to another host, which the library will not follow on a
            # socket it was handed. It opens its own instead.
            LOGGER.warning("no packet timestamps on this connection: %s", error)
            source.close()
            self._connect = connect(self.url, **self.options)
            return await self._connect.__aenter__()
        except BaseException:
            source.close()
            raise

    async def __aexit__(self, *exception: object) -> bool | None:
        return await self._connect.__aexit__(*exception)


def open_websocket(url: str, *, stamped: bool = True, **options: Any) -> Any:
    """`websockets.connect(url, **options)`, stamping what it receives if possible."""
    # A proxy is left to the library: the packets would be the proxy's anyway.
    if stamped and sys.platform == "linux" and not urllib.request.getproxies():
        return StampedWebSocket(url, options)
    from websockets.asyncio.client import connect

    return connect(url, **options)
