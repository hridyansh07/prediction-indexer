"""One lane, several sockets, one tape.

Every socket carries the same subscription, and `merge.py` decides which copy of
each update is written. The tape therefore reads as one connection that outlives
any of its sockets: `connection_opened` when the first one opens,
`connection_closed` when the last one is gone, and `books_ended` for a market
that no remaining socket can carry on.

Two things keep books alive that a single socket would lose:

* **Targets change in place.** Markets are added and removed on the open sockets.
  Reconnecting for them used to be nearly every gap there was.
* **A socket that drops is replaced while the others carry on.**

What is not written is a repeat, or a change to a book this socket was never
given. Both are counted and reported on the tape in `socket_report`. Everything
else is written verbatim, including shapes this code does not recognise.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import Counter
from typing import Any

from splices.common.arrival import Arrival
from splices.common.base import BaseSplice, Transport
from splices.common.envelope import KIND_CONTROL, KIND_FAULT, KIND_VENUE_FRAME, unsequenced_cursor
from splices.common.merge import BookMerge, Change
from targeter.targets import TargetSet, load_targets

__all__ = ["MergedSplice", "Socket", "SocketFault"]

#: How often a socket's own duties run. Between them the loop only receives.
TEND_SECONDS = 0.25
#: How long a subscribed market may go without its first book before it is asked
#: for again, and the bounds between repeated requests for the same one. A market
#: that has already finished never answers, so the interval grows.
FIRST_BOOK_SECONDS = 20.0
RETRY_SECONDS = 60.0
MAX_RETRY_SECONDS = 600.0
#: Shortest time between two requests for one market's book on one socket, so a
#: market that keeps breaking cannot turn into a stream of commands.
MIN_REQUEST_GAP_SECONDS = 5.0
#: A connection open this long was healthy, so its loss starts the backoff over.
HEALTHY_SECONDS = 60.0


class SocketFault(RuntimeError):
    """This socket can no longer be trusted and has to be replaced."""


class Socket:
    """One of the lane's connections, and what it has been asked for."""

    def __init__(self, index: int, now: float) -> None:
        self.index = index
        self.opened_at = now
        self.last_frame_at = now
        #: Everything subscribed on this connection, in the order asked.
        self.assets: dict[str, None] = {}
        self.digest: str | None = None
        #: market -> (when to ask for its book, how long to wait after asking)
        self.ask: dict[str, tuple[float, float]] = {}
        self.asked_at: dict[str, float] = {}
        #: Raised by the loop after the frame that explains it has been written.
        self.fault: Exception | None = None
        #: Since when this socket has been owed a change another one was sent.
        self.silent_since: float | None = None
        #: The tape's positions at the last sweep, to notice a market that stopped.
        self.marks: dict[str, Any] = {}
        self.counts: Counter[str] = Counter()
        self.announced = False
        self.next_tend = 0.0
        self.next_heartbeat = now
        self.next_sweep = now
        self.next_report = now


class MergedSplice(BaseSplice):
    """The loop shared by every venue whose updates can be told apart.

    A venue supplies `merge_frame`, the subscription messages, and a way to ask
    for a book again.
    """

    target_change_event = "subscription_updated"
    #: Whether the venue numbers one market's changes consecutively.
    dense_positions = True
    #: Whether asking for a book again interrupts the one this socket has.
    refresh_interrupts_book = False

    def __init__(
        self,
        *args: Any,
        sockets: int = 2,
        socket_stagger_seconds: float = 10.0,
        snapshot_max_age_seconds: float = 600.0,
        snapshot_sweep_seconds: float = 30.0,
        silence_seconds: float = 15.0,
        report_seconds: float = 60.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        if not isinstance(sockets, int) or isinstance(sockets, bool) or sockets < 1:
            raise ValueError("sockets must be a positive integer")
        self.sockets = sockets
        #: Sockets open apart so that a venue closing connections by age never
        #: closes all of them at once.
        self.socket_stagger_seconds = float(socket_stagger_seconds)
        #: How old a market's last book on the tape may get before another is
        #: asked for. Reconnects used to supply them by accident; without any, a
        #: reader starting mid-tape would never find one. 0 turns this off.
        self.snapshot_max_age_seconds = float(snapshot_max_age_seconds)
        self.snapshot_sweep_seconds = float(snapshot_sweep_seconds)
        self.silence_seconds = float(silence_seconds)
        self.report_seconds = float(report_seconds)

        self.merge = BookMerge(sockets, dense=self.dense_positions)
        self._targets: TargetSet | None = None
        self._wanted: frozenset[str] = frozenset()
        self._open: dict[int, Socket] = {}
        self._opened_at = 0.0
        self._epoch_over = True
        self._stopping = asyncio.Event()
        #: Held from deciding about a frame until it is queued. The queue may make
        #: a writer wait, and a second socket deciding meanwhile would reach the
        #: tape first with a later update.
        self._tape = asyncio.Lock()
        self._booked_at: dict[str, float] = {}
        self._refresh: dict[str, tuple[float, float]] = {}

    # -- venue hooks -------------------------------------------------------

    def new_socket(self, index: int, now: float) -> Socket:
        return Socket(index, now)

    def merge_frame(self, socket: Socket, text: str) -> tuple[str, str] | None:
        """`(stream, payload)` to write for one message, or None for a repeat.

        Sets `socket.fault` when the message shows the connection is unusable; the
        loop raises it once the message is on the tape.
        """
        raise NotImplementedError

    async def subscribe(self, transport: Transport, socket: Socket, assets: list[str]) -> None:
        """The first subscription on a new connection."""
        raise NotImplementedError

    async def change_subscription(
        self, transport: Transport, socket: Socket, added: list[str], removed: list[str]
    ) -> bool:
        """Add and remove markets in place. False means not possible yet."""
        raise NotImplementedError

    async def request_books(self, transport: Transport, socket: Socket, assets: list[str]) -> bool:
        """Ask for a new snapshot of these markets. False means not possible now."""
        raise NotImplementedError

    async def flush(self, transport: Transport, socket: Socket, now: float) -> None:
        """Send whatever the venue needs spread over time."""
        return None

    def subscription_complete(self, socket: Socket) -> bool:
        return True

    def lead(self, socket: Socket) -> bool:
        """The one socket whose copy is taken where copies cannot be compared."""
        return socket.index == min(self._open, default=socket.index)

    # -- what a venue reports back -----------------------------------------

    def note_book(self, asset: str) -> None:
        self._booked_at[asset] = time.monotonic()
        self._refresh.pop(asset, None)

    def take_change(
        self, socket: Socket, asset: str, number: int | None, run: Any = None
    ) -> bool:
        verdict = self.merge.change(socket.index, asset, number, run)
        if verdict is Change.NEW:
            # Every other socket following this market is due a copy. Books do not
            # count: one that was asked for answers only the socket that asked.
            for other in self._open.values():
                if (
                    other is not socket
                    and other.silent_since is None
                    and self.merge.follows(other.index, asset)
                ):
                    other.silent_since = socket.last_frame_at
            return True
        socket.counts[verdict.value] += 1
        if verdict is Change.HOLE:
            self._ask_soon(socket, asset, time.monotonic())
        return False

    def take_snapshot(
        self, socket: Socket, asset: str, number: int | None, run: Any = None
    ) -> bool:
        fresh = self.merge.snapshot(socket.index, asset, number, run)
        if not fresh and self._book_is_old(asset, time.monotonic()):
            # At the tape's own position it is the same book, so writing it again
            # is always safe, and it is what gives a quiet market a recent one.
            fresh = self.merge.at(socket.index, asset) == self.merge.written.get(asset)
        if fresh:
            self.note_book(asset)
            return True
        socket.counts[Change.REPEAT.value] += 1
        return False

    def _book_is_old(self, asset: str, now: float) -> bool:
        age = self.snapshot_max_age_seconds
        return bool(age) and now - self._booked_at.get(asset, now) >= age

    def _ask_soon(self, socket: Socket, asset: str, now: float) -> None:
        due = now
        if asset in socket.asked_at:
            due = max(now, socket.asked_at[asset] + MIN_REQUEST_GAP_SECONDS)
        socket.ask[asset] = (due, RETRY_SECONDS)
        socket.next_tend = min(socket.next_tend, due)

    # -- the tape ----------------------------------------------------------

    def _begin_epoch(self) -> None:
        self._epoch = uuid.uuid4().hex
        self._local_counter = 0
        self._epoch_over = False
        self.spool.begin_epoch(self._epoch)

    async def _open_on_tape(self, socket: Socket, targets: TargetSet) -> None:
        if self._epoch_over:
            self._begin_epoch()
        if not self._open:
            self._opened_at = time.monotonic()
            await self._emit_control(
                "connection_opened",
                {
                    "target_digest": targets.digest,
                    "target_count": len(targets),
                    "asset_ids": list(targets.asset_ids()),
                    "targets_path": targets.source_path,
                    "target_metadata_digest": targets.metadata_digest,
                    "target_metadata_path": targets.metadata_path,
                    "delivers_deltas": self.delivers_deltas,
                    "fsync_interval_seconds": self.spool.fsync_interval_seconds,
                    "repaired_bytes_on_start": self._repaired_bytes,
                    "clock_scope": self.clock.scope.as_record(),
                    **self.connection_detail(targets),
                },
            )
        self._open[socket.index] = socket
        await self._emit_control(
            "socket_opened",
            {"socket": socket.index, "sockets": self.sockets, "target_digest": targets.digest},
        )

    async def _close_on_tape(self, socket: Socket, reason: str, error: Exception | None) -> None:
        was_open = self._open.pop(socket.index, None) is not None
        self.merge.lose(socket.index)
        if was_open:
            await self._report(socket)
        await self._emit_control(
            "socket_closed",
            {
                "socket": socket.index,
                "reason": reason,
                "error_type": type(error).__name__ if error else None,
                "error": (str(error)[:500] or type(error).__name__) if error else None,
                "seconds_open": round(time.monotonic() - socket.opened_at, 3),
            },
            kind=KIND_FAULT if error else KIND_CONTROL,
        )
        if was_open and not self._open:
            # Ends every book at once, so none is named.
            self.merge.ended.clear()
            await self._emit_control(
                "connection_closed",
                {
                    "seconds_open": round(time.monotonic() - self._opened_at, 3),
                    "records_this_epoch": self._local_counter,
                },
            )
            self._epoch_over = True
        await self._tell_ended()

    async def _tell_ended(self) -> None:
        """Books nothing can carry on. Replay must not go on using them."""
        if not self.merge.ended:
            return
        ended = sorted(set(self.merge.ended))
        self.merge.ended.clear()
        now = time.monotonic()
        for socket in self._open.values():
            for asset in ended:
                # The next book may be numbered lower than the one that ended.
                socket.marks.pop(asset, None)
                if asset in socket.assets:
                    self._ask_soon(socket, asset, now)
        await self._emit_control("books_ended", {"asset_ids": ended})

    async def _report(self, socket: Socket) -> None:
        counts = socket.counts
        await self._emit_control(
            "socket_report",
            {
                "socket": socket.index,
                "frames": counts["frames"],
                "written": counts["written"],
                "trimmed": counts["trimmed"],
                "repeats": counts["repeat"],
                "early": counts["early"],
                "holes": counts["hole"],
            },
        )

    async def _receive(
        self, socket: Socket, message: str | bytes, arrival: Arrival | None = None
    ) -> None:
        if isinstance(message, bytes):
            try:
                text = message.decode("utf-8")
            except UnicodeDecodeError:
                async with self._tape:
                    await self._emit_control(
                        "frame_not_utf8", {"bytes": len(message)}, kind=KIND_FAULT
                    )
                text = message.decode("utf-8", errors="replace")
        else:
            text = message
        async with self._tape:
            socket.last_frame_at = time.monotonic()
            socket.counts["frames"] += 1
            self.frames += 1
            kept = self.merge_frame(socket, text)
            if kept is not None:
                stream, payload = kept
                socket.counts["written"] += 1
                await self._emit(
                    stream=stream,
                    kind=KIND_VENUE_FRAME,
                    payload=payload,
                    # Never the venue's sequence, even where a frame carries one.
                    # That numbers one socket's messages, and these come from
                    # several with the repeats taken out.
                    cursor=unsequenced_cursor(self._local_counter + 1),
                    arrival=arrival,
                )
            if self.merge.ended:
                await self._tell_ended()
        # Again, because a full writer queue may have held this up. That is no
        # reason to think the venue went quiet.
        socket.last_frame_at = time.monotonic()
        if socket.fault is not None:
            raise socket.fault

    def heard_data(self, socket: Socket) -> None:
        socket.silent_since = None

    # -- one socket --------------------------------------------------------

    async def _pause(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stopping.wait(), timeout=max(seconds, 0.0))
        except asyncio.TimeoutError:
            pass

    async def _keep_socket(self, index: int, max_connections: int | None) -> None:
        if index:
            await self._pause(index * self.socket_stagger_seconds)
        attempt = opened = 0
        while not self._stopping.is_set():
            if max_connections is not None and opened >= max_connections:
                return
            if not self._wanted:
                await self._pause(self.loop_wake_seconds)
                continue
            attempt += 1
            opened += 1
            self.connections += 1
            if await self._run_socket(index) >= HEALTHY_SECONDS:
                attempt = 0
            await self._pause(self.backoff.delay(max(attempt, 1)))

    async def _run_socket(self, index: int) -> float:
        """One connection of one socket. Returns how long it lasted."""
        started = time.monotonic()
        socket = self.new_socket(index, started)
        reason = "failed"
        error: Exception | None = None
        closed = False

        async def close() -> None:
            nonlocal closed
            if not closed:
                closed = True
                async with self._tape:
                    await self._close_on_tape(socket, reason, error)

        try:
            async with self.open_connection() as transport:
                try:
                    async with self._tape:
                        targets = self._targets
                        now = time.monotonic()
                        socket = self.new_socket(index, now)
                        socket.next_heartbeat = now + self.heartbeat_seconds
                        socket.next_sweep = now + self.snapshot_sweep_seconds
                        await self._open_on_tape(socket, targets)
                    await self._serve(transport, socket, targets)
                    reason = "time_limit" if self._stopping.is_set() else "no_targets"
                except asyncio.CancelledError:
                    reason = "cancelled"
                    raise
                except Exception as caught:  # noqa: BLE001 - a recordable event
                    error = caught
                finally:
                    # Before the close handshake, which can take a second. Until
                    # this is written a reader still trusts what the socket held.
                    await close()
        except Exception as caught:  # noqa: BLE001 - every failure is a recordable event
            error = error or caught
        except asyncio.CancelledError:
            reason = "cancelled"
            raise
        finally:
            await close()
        return time.monotonic() - started

    async def _serve(self, transport: Transport, socket: Socket, targets: TargetSet) -> None:
        # Nothing is left open for an empty list: to Kalshi a subscription without a
        # market filter means every market on the exchange.
        if not targets.asset_ids():
            return
        socket.digest = targets.digest
        self._subscribed(socket, targets.asset_ids())
        await self.subscribe(transport, socket, list(targets.asset_ids()))
        while self._wanted and not self._stopping.is_set():
            now = time.monotonic()
            if now >= socket.next_tend:
                socket.next_tend = now + min(TEND_SECONDS, self.loop_wake_seconds)
                await self._tend(transport, socket, now)
            try:
                message = await asyncio.wait_for(
                    transport.recv(), timeout=self.loop_wake_seconds
                )
            except asyncio.TimeoutError:
                continue
            await self._receive(socket, message, self._arrival(transport))

    def _subscribed(self, socket: Socket, assets: Any) -> None:
        due = time.monotonic() + FIRST_BOOK_SECONDS
        for asset in assets:
            socket.assets[asset] = None
            socket.ask[asset] = (due, RETRY_SECONDS)

    async def _tend(self, transport: Transport, socket: Socket, now: float) -> None:
        """Everything a socket does besides receive."""
        await self.flush(transport, socket, now)
        targets = self._targets
        if socket.digest != targets.digest:
            added = [asset for asset in targets.asset_ids() if asset not in socket.assets]
            removed = [asset for asset in socket.assets if asset not in self._wanted]
            if await self.change_subscription(transport, socket, added, removed):
                socket.digest = targets.digest
                socket.announced = False
                for asset in removed:
                    del socket.assets[asset]
                    socket.ask.pop(asset, None)
                self._subscribed(socket, added)
        if not socket.announced and self.subscription_complete(socket):
            socket.announced = True
            async with self._tape:
                await self._emit_control(
                    "subscription_sent",
                    {
                        "socket": socket.index,
                        "target_digest": targets.digest,
                        "target_count": len(targets),
                    },
                )
        if self.heartbeat_seconds:
            if now >= socket.next_heartbeat:
                socket.next_heartbeat = now + self.heartbeat_seconds
                await self.send_heartbeat(transport)
            if now - socket.last_frame_at > 3 * self.heartbeat_seconds:
                raise SocketFault("no reply to three heartbeats")
        if socket.silent_since is not None and now - socket.silent_since > self.silence_seconds:
            raise SocketFault(
                f"no market data for {self.silence_seconds:g}s while another socket had some"
            )
        await self._ask_for_books(transport, socket, now)
        if self.report_seconds and now >= socket.next_report:
            if socket.next_report > socket.opened_at:
                async with self._tape:
                    await self._report(socket)
            socket.next_report = now + self.report_seconds

    async def _ask_for_books(self, transport: Transport, socket: Socket, now: float) -> None:
        index = socket.index
        missing = []
        for asset, (due, wait) in list(socket.ask.items()):
            if self.merge.follows(index, asset):
                del socket.ask[asset]
            elif now >= due:
                missing.append(asset)
        if missing and await self._request(transport, socket, missing, "missing"):
            for asset in missing:
                wait = socket.ask[asset][1]
                socket.ask[asset] = (now + wait, min(2 * wait, MAX_RETRY_SECONDS))
                socket.asked_at[asset] = now

        if not self.snapshot_sweep_seconds or now < socket.next_sweep:
            return
        socket.next_sweep = now + self.snapshot_sweep_seconds
        stalled = self.merge.stalled(index, socket.marks)
        socket.marks = dict(self.merge.written)
        if stalled:
            # Another socket was sent changes this one never got, and it has been
            # a whole sweep. Nothing arrived to show a hole, so say it here.
            socket.counts["hole"] += len(stalled)
            async with self._tape:
                self.merge.lose(index, stalled)
                await self._tell_ended()
            for asset in stalled:
                self._ask_soon(socket, asset, now)
        if not self.snapshot_max_age_seconds:
            return
        old = []
        for asset in socket.assets:
            if not self._book_is_old(asset, now):
                continue
            due, _ = self._refresh.get(asset, (now, RETRY_SECONDS))
            # A socket that trails the tape would answer with a book the tape has
            # already passed, so the one that is level with it asks.
            if now < due or self.merge.at(index, asset) != self.merge.written.get(asset):
                continue
            if not self.merge.follows(index, asset):
                continue
            if self.refresh_interrupts_book and not self.merge.covered(asset, without=index):
                continue
            old.append(asset)
        old = old[: self.refresh_limit]
        if old:
            for asset in old:
                wait = self._refresh.get(asset, (now, RETRY_SECONDS))[1]
                self._refresh[asset] = (now + wait, min(2 * wait, MAX_RETRY_SECONDS))
            if self.refresh_interrupts_book:
                async with self._tape:
                    self.merge.lose(index, old)
                    await self._tell_ended()
                for asset in old:
                    socket.ask[asset] = (now + FIRST_BOOK_SECONDS, RETRY_SECONDS)
            await self._request(transport, socket, old, "old")

    #: Most books asked for again in one sweep.
    refresh_limit = 1000

    async def _request(
        self, transport: Transport, socket: Socket, assets: list[str], reason: str
    ) -> bool:
        if not await self.request_books(transport, socket, assets):
            return False
        async with self._tape:
            await self._emit_control(
                "books_requested",
                {"socket": socket.index, "reason": reason, "asset_ids": assets},
            )
        return True

    # -- the lane ----------------------------------------------------------

    async def _run_until_stopped(
        self,
        *,
        started: float,
        attempt: int,
        stop_after_seconds: float | None,
        max_connections: int | None,
    ) -> dict[str, Any]:
        def expired() -> bool:
            return (
                stop_after_seconds is not None
                and time.monotonic() - started >= stop_after_seconds
            )

        # An unreadable file before anything is captured is the caller's to see.
        self._use_targets(load_targets(self.targets_path, venue=self.venue))
        self._begin_epoch()
        tasks = [
            asyncio.create_task(self._keep_socket(index, max_connections))
            for index in range(self.sockets)
        ]
        next_poll = time.monotonic() + self.target_poll_seconds
        cancelled = False
        try:
            while True:
                done, pending = await asyncio.wait(tasks, timeout=self.loop_wake_seconds)
                for task in done:
                    task.result()
                if not pending:
                    break
                if expired():
                    async with self._tape:
                        await self._emit_control("connection_closing", {"reason": "time_limit"})
                    self._stopping.set()
                    await asyncio.gather(*tasks)
                    break
                if time.monotonic() >= next_poll:
                    next_poll = time.monotonic() + self.target_poll_seconds
                    await self._poll_targets()
        except asyncio.CancelledError:
            cancelled = True
            # A dead writer takes no more records, and a socket may be waiting on it
            # with the tape held.
            if self.spool.failure is None:
                async with self._tape:
                    await self._emit_control("connection_closing", {"reason": "cancelled"})
            raise
        finally:
            # Before cancelling: a socket that fails to write its own end would take
            # that for a lost connection and open another.
            self._stopping.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if cancelled:
                self.spool.sync()
        return self.summary()

    def _use_targets(self, targets: TargetSet) -> None:
        self._targets = targets
        self._wanted = frozenset(targets.asset_ids())

    async def _poll_targets(self) -> None:
        async with self._tape:
            before = self._wanted
            latest = await self._reload_targets(self._targets)
            if latest is None:
                return
            self._use_targets(latest)
            # `subscription_updated` names these, which is what ends their books.
            gone = before - self._wanted
            self.merge.forget(gone)
            for asset in gone:
                self._booked_at.pop(asset, None)
                self._refresh.pop(asset, None)
            now = time.monotonic()
            for socket in self._open.values():
                for asset in gone:
                    socket.marks.pop(asset, None)
                for asset in self._wanted - before:
                    # Taken out and put back before this socket acted on either, so
                    # it never left the subscription and no book is on its way.
                    if asset in socket.assets:
                        self._ask_soon(socket, asset, now)
                socket.next_tend = 0.0

    def summary(self) -> dict[str, Any]:
        return {**super().summary(), "sockets": self.sockets}
