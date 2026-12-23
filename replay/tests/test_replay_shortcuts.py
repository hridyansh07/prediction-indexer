"""Speed shortcuts must decide exactly what the slow path decides."""

import json
import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from replay import preparation
from replay.economic_sdk.runtime import Runtime
from replay.preparation import encoded, encoded_line
from replay.streams import protocol
from replay.streams.protocol import ProtocolError, decode
from replay.tests.economic_scenarios import M, ladder, operations, v2_policy
from replay.tests.test_cross_venue_arbitrage import Harness as CrossVenue
from replay.tests.test_same_venue_complement import Harness as Complement
from replay.tests.test_same_venue_multi_market import Harness as MultiMarket


def slow(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def random_value(rng, depth=0):
    kind = rng.randrange(6 if depth > 3 else 8)
    if kind == 0:
        return rng.choice((None, True, False))
    if kind == 1:
        return rng.choice((0, -1, 2**53, 2**63 - 1, 2**63, 2**64 - 1, 2**64, -2**63, -2**63 - 1, 10**30))
    if kind < 6:
        return "".join(rng.choice("aZ09 \"\\/\b\f\n\r\t\x00\x1f\x7f\x80é€\u2028\ufeff\U0001f600") for _ in range(rng.randrange(6)))
    if kind == 6:
        return rng.choice((list, tuple))(random_value(rng, depth + 1) for _ in range(rng.randrange(4)))
    return {random_value(rng, 9) if rng.random() < 0.02 else f"{rng.choice('aé￿𐀀Z')}{i}": random_value(rng, depth + 1)
            for i in range(rng.randrange(5))}


class CanonicalBytesTests(unittest.TestCase):
    def test_the_fast_encoder_writes_what_json_writes(self):
        rng, fast = random.Random(3), 0
        for _ in range(4000):
            value = {"row": random_value(rng)}
            try:
                expected = slow(value)
            except TypeError:   # keys json cannot sort or write
                with self.assertRaises(TypeError):
                    encoded(value)
                continue
            self.assertEqual(encoded(value), expected)
            self.assertEqual(encoded_line(value), expected + b"\n")
            fast += preparation._fast(value, preparation._SORTED) is not None
        self.assertGreater(fast, 1000)

    def test_what_the_slow_encoder_refuses_stays_refused(self):
        loop = []
        loop.append(loop)
        for value, error in ((float("nan"), ValueError), (float("inf"), ValueError), (loop, ValueError),
                             ("\ud800", UnicodeEncodeError), ({1, 2}, TypeError)):
            with self.subTest(value=repr(value)[:20]), self.assertRaises(error):
                encoded({"x": value})
        self.assertEqual(encoded({"x": 0.1, "y": 1e16}), slow({"x": 0.1, "y": 1e16}))

    def test_the_fast_row_reader_accepts_only_what_the_strict_reader_accepts(self):
        rng = random.Random(5)
        rows = [b'{"a":1,"a":1}\n', b'{"a":NaN}\n', b'{"a":Infinity}\n', b'{"a":1}\n', b'{"a": 1}\n', b'{"b":1,"a":2}\n',
                b'{"a":18446744073709551616}\n', b'{"a":1.50}\n', b'{"a":"\\u0041"}\n', b'{"a":"\xff"}\n', b'{"a":1}\n\n', b'\n', b'{"a":1']
        for _ in range(1000):
            try:
                rows.append(slow({"r": random_value(rng, 2)}) + b"\n")
            except TypeError:   # keys json cannot sort or write
                pass

        def read(row):
            try:
                return decode(row, 1 << 20)
            except ProtocolError as error:
                return str(error)
        for row in rows:
            observed = read(row)
            with patch.object(protocol, "_canonical_row", return_value=None):
                self.assertEqual(observed, read(row), row)


class QuietCutTests(unittest.TestCase):
    """``Runtime._quiet`` skips cuts no declared input can see; the outputs must not show it."""

    @staticmethod
    def drive(h, seed):
        rng = random.Random(seed)
        h.window()
        books = sorted((p["instrument"], p["orientation"], int(p["price_scale"])) for p in h.initial["plans"])
        time = 11
        for _ in range(260):
            time = min(39, time + (rng.random() < 0.12))
            instrument, orientation, scale = rng.choice(books)
            book, unit = h.decoder.books[instrument, orientation], 10**scale
            quantity = rng.choice((1, 3, 20, 400)) * (M if scale == 3 else 1)
            if instrument.startswith("polymarket:") and scale == 3 and book.validity == "usable" and rng.random() < 0.93:
                side = rng.choice(("bid", "ask"))
                price = rng.randrange(1, 430) if side == "bid" else rng.randrange(440, 999)
                known = [p for p, _ in book.levels(side)]
                if known and rng.random() < 0.5:
                    price = rng.choice(known)
                operations(h, time, instrument, orientation, side, price,
                           0 if price in known and rng.random() < 0.5 else quantity)
            elif rng.random() < 0.06:
                ladder(h, time, instrument, orientation, why={"kind": "connection_closed"})
            else:
                kalshi = instrument.startswith("kalshi:")

                def side(low, high, reverse):
                    prices = rng.sample(range(low * unit // 1000, high * unit // 1000), rng.randrange(1, 6))
                    return [(p, quantity) for p in sorted(prices, reverse=reverse)]
                ladder(h, time, instrument, orientation, asks=() if kalshi else side(440, 700, False),
                       bids=side(300, 600, True) if kalshi else side(200, 430, True))

    def outputs(self, make, seed, *, shortcut):
        taken = []
        original = Runtime._quiet

        def quiet(runtime, *args):
            result = original(runtime, *args) if shortcut else False
            taken.append(result)
            return result
        with tempfile.TemporaryDirectory() as directory, patch.object(Runtime, "_quiet", quiet):
            h = make(Path(directory))
            try:
                self.drive(h, seed)
                h.finish()
            finally:
                for writer in h.strategy.writers.values():
                    writer.stream.close()
            return {p.relative_to(h.output).as_posix(): p.read_bytes()
                    for p in h.output.rglob("*") if p.is_file()}, sum(taken)

    def test_skipping_quiet_cuts_changes_no_output_byte(self):
        audited = v2_policy(audit_intervals=True)
        for name, make in (("complement", lambda root: Complement(root, known=True, pairs=True, policy=audited)),
                           ("cross", lambda root: CrossVenue(root, policy={"audit_intervals": True})),
                           ("multi", MultiMarket)):
            episodes = 0
            for seed in range(4):
                with self.subTest(strategy=name, seed=seed):
                    observed, taken = self.outputs(make, seed, shortcut=True)
                    expected, _ = self.outputs(make, seed, shortcut=False)
                    self.assertEqual(observed.keys(), expected.keys())
                    self.assertEqual([k for k in expected if observed[k] != expected[k]], [])
                    self.assertGreater(taken, 0)
                    episodes += expected["episodes.ndjson"].count(b"\n")
            self.assertGreater(episodes, 0, name)


if __name__ == "__main__":
    unittest.main()
