"""Packet arrival times: read from the kernel, and kept with the right message."""

from __future__ import annotations

import asyncio
import socket
import ssl
import sys
import time
import unittest
from unittest import mock

from splices.common import arrival
from splices.common.arrival import Arrival, StampedSocket, StampedWebSocket, open_websocket

SECOND = 1_000_000_000


def control(kernel: int = 0, card: int = 0) -> list[tuple[int, int, bytes]]:
    data = arrival.STAMPS.pack(*divmod(kernel, SECOND), 0, 0, *divmod(card, SECOND))
    return [(socket.SOL_SOCKET, arrival.SO_TIMESTAMPING, data)]


class NumberedSocket(StampedSocket):
    """Real reads with invented stamps: the n-th read arrived at n seconds."""

    reads = 0

    def _count(self, result):
        self.reads += 1
        return (result[0], control(kernel=self.reads * SECOND), *result[2:])

    def recvmsg(self, *args):
        return self._count(super().recvmsg(*args))

    def recvmsg_into(self, *args):
        return self._count(super().recvmsg_into(*args))


def tls() -> tuple[ssl.SSLContext, ssl.SSLContext]:
    """A server and a client that trust each other by a shared key, so no files."""
    server, client = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    client.check_hostname = False
    client.verify_mode = ssl.CERT_NONE
    for context in (server, client):
        context.maximum_version = ssl.TLSVersion.TLSv1_2
        context.set_ciphers("PSK")
    server.set_psk_server_callback(lambda identity: b"test")
    client.set_psk_client_callback(lambda hint: ("test", b"test"))
    return server, client


class ReadStampsTests(unittest.TestCase):
    def test_reports_whichever_clocks_answered(self) -> None:
        self.assertEqual(arrival.read_stamps(control(kernel=5 * SECOND + 7)), Arrival(None, 5 * SECOND + 7))
        self.assertEqual(arrival.read_stamps(control(card=3 * SECOND)), Arrival(3 * SECOND, None))
        self.assertEqual(arrival.read_stamps(control(5 * SECOND, 3 * SECOND)), Arrival(3 * SECOND, 5 * SECOND))

    def test_no_stamp_is_none(self) -> None:
        self.assertIsNone(arrival.read_stamps([]))
        self.assertIsNone(arrival.read_stamps(control()))
        self.assertIsNone(arrival.read_stamps(control(card=-5 * SECOND)))
        self.assertIsNone(arrival.read_stamps([(socket.SOL_SOCKET, arrival.SO_TIMESTAMPING, b"short")]))
        self.assertIsNone(arrival.read_stamps([(socket.IPPROTO_TCP, 36, control(1)[0][2])]))


@unittest.skipUnless(hasattr(ssl.SSLContext, "set_psk_client_callback"), "needs Python 3.13")
class StampedWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def exchange(self, handler, client, *, make=NumberedSocket):
        from websockets.asyncio.server import serve

        server_tls, client_tls = tls()

        def numbered(family, kind, protocol):
            made = make(family, kind, protocol)
            made.setblocking(False)
            return made

        async with serve(handler, "127.0.0.1", 0, ssl=server_tls) as server:
            port = server.sockets[0].getsockname()[1]
            with mock.patch.object(arrival, "stamping_socket", numbered):
                async with StampedWebSocket(
                    f"wss://127.0.0.1:{port}", {"ssl": client_tls, "max_size": None}
                ) as transport:
                    return await client(transport)

    async def test_each_message_keeps_the_stamp_of_the_read_that_completed_it(self) -> None:
        go = asyncio.Event()

        async def handler(connection) -> None:
            await connection.send("one")
            await asyncio.sleep(0.05)
            await connection.send("two")
            await asyncio.sleep(0.05)

            async def parts():
                yield "thr"
                await asyncio.sleep(0.05)
                yield "ee"

            await connection.send(parts())
            go.set()
            await connection.wait_closed()

        async def client(transport):
            # Everything is waiting in the library before the first `recv`.
            await go.wait()
            await asyncio.sleep(0.05)
            got = [(await transport.recv(), transport.arrival) for _ in range(3)]
            return got, transport._source.reads

        got, reads = await self.exchange(handler, client)
        self.assertEqual([text for text, _ in got], ["one", "two", "three"])
        one, two, three = (stamp.kernel_ns // SECOND for _, stamp in got)
        # The third message came in parts, a read each, and finished with the last.
        self.assertEqual((two, three, reads), (one + 1, one + 1 + (reads - two), reads))
        self.assertGreaterEqual(three - two, 2)

    async def test_a_receive_that_times_out_does_not_shift_the_stamps(self) -> None:
        async def handler(connection) -> None:
            for number in range(40):
                await connection.send(str(number))
                await asyncio.sleep(0.003)
            await connection.wait_closed()

        async def client(transport):
            got = []
            while len(got) < 40:
                try:
                    text = await asyncio.wait_for(transport.recv(), timeout=0.002)
                except asyncio.TimeoutError:
                    continue
                got.append((int(text), transport.arrival.kernel_ns))
            return got, len(transport._arrivals)

        got, left = await self.exchange(handler, client)
        self.assertEqual([number for number, _ in got], list(range(40)))
        self.assertEqual([stamp for _, stamp in got], sorted(stamp for _, stamp in got))
        self.assertEqual(left, 0)

    async def test_large_messages_and_pings_do_not_disturb_the_order(self) -> None:
        async def handler(connection) -> None:
            await connection.ping()
            await connection.send("x" * 3_000_000)
            await connection.ping()
            await connection.send("end")
            await connection.wait_closed()

        async def client(transport):
            return [(len(await transport.recv()), transport.arrival.kernel_ns) for _ in range(2)]

        (large, first), (small, second) = await self.exchange(handler, client)
        self.assertEqual((large, small), (3_000_000, 3))
        self.assertGreater(first, 2 * SECOND)
        self.assertGreaterEqual(second, first)

    @unittest.skipUnless(sys.platform == "linux", "Linux answers with packet timestamps")
    async def test_linux_stamps_a_real_socket(self) -> None:
        async def handler(connection) -> None:
            # Linux starts stamping a few milliseconds after the machine's first
            # socket asks, and a handshake on localhost is over before that.
            await asyncio.sleep(0.1)
            await connection.send("one")
            await connection.wait_closed()

        async def client(transport):
            await asyncio.sleep(0.3)
            await transport.recv()
            return transport.arrival, time.time_ns()

        made = arrival.stamping_socket(socket.AF_INET, socket.SOCK_STREAM, 0)
        self.assertIsNotNone(made)
        made.close()
        real = arrival.stamping_socket
        stamp, seen = await self.exchange(handler, client, make=real)
        # Received about 0.2 s before anybody asked for it.
        self.assertGreater(seen - stamp.kernel_ns, SECOND // 10)
        self.assertLess(seen - stamp.kernel_ns, 5 * SECOND)

    async def test_without_stamps_the_connection_still_opens(self) -> None:
        from websockets.asyncio.server import serve

        async def handler(connection) -> None:
            await connection.send("one")
            await connection.wait_closed()

        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            with (
                mock.patch.object(socket.socket, "setsockopt", side_effect=OSError("refused")),
                self.assertLogs(arrival.LOGGER, "WARNING"),
            ):
                self.assertIsNone(arrival.stamping_socket(socket.AF_INET, socket.SOCK_STREAM, 0))
            with mock.patch.object(arrival, "stamping_socket", return_value=None):
                async with StampedWebSocket(f"ws://127.0.0.1:{port}", {}) as transport:
                    self.assertEqual(await transport.recv(), "one")
                    self.assertIsNone(getattr(transport, "arrival", None))

    async def test_a_refused_connection_raises_and_leaves_no_socket(self) -> None:
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        made: list[socket.socket] = []

        def numbered(*address):
            made.append(NumberedSocket(*address))
            made[-1].setblocking(False)
            return made[-1]

        with mock.patch.object(arrival, "stamping_socket", numbered), self.assertRaises(OSError):
            async with StampedWebSocket(f"ws://127.0.0.1:{port}", {}):
                self.fail("connected to nothing")
        self.assertEqual([one.fileno() for one in made], [-1])


class OpenWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_stamps_only_on_linux_unproxied_and_when_asked(self) -> None:
        def opened(platform: str, proxies: dict[str, str], stamped: bool) -> bool:
            with (
                mock.patch.object(arrival.sys, "platform", platform),
                mock.patch.object(arrival.urllib.request, "getproxies", return_value=proxies),
            ):
                return isinstance(open_websocket("ws://localhost:1", stamped=stamped), StampedWebSocket)

        self.assertTrue(opened("linux", {}, True))
        self.assertFalse(opened("linux", {}, False))
        self.assertFalse(opened("darwin", {}, True))
        self.assertFalse(opened("linux", {"https": "http://proxy:3128"}, True))


if __name__ == "__main__":
    unittest.main()
