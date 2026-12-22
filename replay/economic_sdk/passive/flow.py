"""Single-spend print/decrease linkage and three coupled queues, in native atoms."""

from collections import deque
from dataclasses import dataclass, field

from replay.streams.protocol import require

MS = 1_000_000
SECOND = 1000 * MS
WINDOW = 100 * MS
UNIT = 10_000
PATHS = ("pessimistic", "neutral", "optimistic")


def zeros():
    return [0, 0, 0]


@dataclass(slots=True)
class Queue:
    size: int
    ahead: list[int]
    filled: list[int] = field(default_factory=zeros)

    def mature(self, depth, drop, residual):
        p, n, o = self.ahead
        cap = depth - drop  # The linked part has already consumed its own print budget.
        self.ahead = [min(p, cap), min(n - residual * min(n, depth) // depth, cap),
                      min(max(0, o - residual), cap)]

    def serve(self, volume, through):
        increments = zeros()
        for i, ahead in enumerate(self.ahead):
            outside = 0 if through else min(volume, ahead)
            self.ahead[i] = 0 if through else ahead - outside
            increments[i] = min(self.size - self.filled[i], volume - outside)
            self.filled[i] += increments[i]
        return increments


@dataclass(slots=True)
class Piece:
    ref: tuple[int, int, int]
    qty: int
    depth: int | None  # None for a print, pre-operation depth for a drop.
    mid: int | None
    order: object  # Only the order present at first sight can receive the slice.
    remaining: int = field(init=False)
    credited: list[int] = field(default_factory=zeros)

    def __post_init__(self):
        self.remaining = self.qty


class Linker:
    """One market. The owner runs deadlines after all cuts at the same time."""

    def __init__(self, stats, schedule, service, uncertain):
        self.stats = stats
        self.schedule = schedule
        self.service = service
        self.uncertain = uncertain
        self.pending = {}
        self.signatures = {}
        self.flow = [0, 0]

    def reset(self):
        for fifo in self.pending.values():
            for piece in fifo:
                name = "censored_print" if piece.depth is None else "censored_drop"
                self.stats[name] += piece.remaining
        self.pending.clear()
        self.signatures.clear()
        self.flow = [0, 0]

    def observe(self, side, price, ns, token, piece):
        trade = piece.depth is None
        self.stats["prints" if trade else "drops"] += piece.qty
        if ns is None or side is None:
            if trade:
                self.stats["unmatched"] += piece.qty
                self.uncertain(piece, "unlinked", piece.qty)
            else:
                self.stats["unclocked"] += piece.qty
            return

        key = side, price, ns // MS
        now = piece.ref[2]
        if trade and token is not None:
            # Pair opposite-token signatures independently of the liquidity budget.
            opposite = (key, piece.qty, 1 - token)
            if opposite in self.signatures:
                self.stats["ambiguous"] += 1
                self._pop(self.signatures, opposite)
            else:
                signature = key, piece.qty, token
                self.signatures.setdefault(signature, deque()).append(piece.ref)
                self.schedule(now + WINDOW, self._expire_signature, signature, piece.ref)

        fifo = self.pending.get(key)
        while fifo and (fifo[0].depth is None) != trade and piece.remaining:
            first = fifo[0]
            size = min(first.remaining, piece.remaining)
            first.remaining -= size
            piece.remaining -= size
            self.stats["linked"] += size
            self.flow[side] += size
            self.schedule(now + 60 * SECOND, self._age, self.flow, side, size)
            if first.order is not None:
                if first.order is piece.order:
                    print_, drop = (piece, first) if trade else (first, piece)
                    self.service(first.order, price, first.mid, print_, drop, size)
                else:
                    self.uncertain(first, "race", size)
            if not first.remaining:
                self._pop(self.pending, key)
        if piece.remaining:
            self.pending.setdefault(key, deque()).append(piece)
            self.schedule(now + WINDOW, self._expire, key, piece)

    @staticmethod
    def _age(flow, side, qty):
        flow[side] -= qty

    @staticmethod
    def _pop(table, key):
        fifo = table[key]
        fifo.popleft()
        if not fifo:
            del table[key]

    def _expire_signature(self, key, ref):
        if key in self.signatures and self.signatures[key][0] == ref:
            self._pop(self.signatures, key)

    def _expire(self, key, piece):
        if key not in self.pending or self.pending[key][0] is not piece:
            return  # Spent or censored in a previous epoch.
        self._pop(self.pending, key)
        if piece.depth is None:
            self.stats["unmatched"] += piece.remaining
            self.uncertain(piece, "unlinked", piece.remaining)
        else:
            self.stats["cancel_proxy"] += piece.remaining
            order = piece.order
            if order is not None and order.live and order.price == key[1]:
                order.queue.mature(piece.depth, piece.qty, piece.remaining)

    def reconcile(self):
        s = self.stats
        require(s["prints"] == s["linked"] + s["unmatched"] + s["censored_print"],
                "passive print conservation")
        require(s["drops"] == s["linked"] + s["cancel_proxy"] + s["unclocked"] + s["censored_drop"],
                "passive drop conservation")
