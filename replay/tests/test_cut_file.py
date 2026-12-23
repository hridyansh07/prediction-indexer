"""The native decoder must show a strategy exactly what the plain one shows it."""

import io
import itertools
import json
import os
import random
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

from replay import cut_file, event_file
from replay.streams.protocol import Decoder, ProtocolError, books_sha256
from replay.tests import test_event_file
from replay.tests.test_event_file import compact, drive, tree, write_event_file
from replay.tests.test_strategy_packages import CASES

LIMIT = 1 << 22
SECTIONS = [frozenset(("record", *s)) for n in range(3) for s in itertools.combinations(("events", "deps"), n)]


class Tape:
    """A random but valid event file: every record shape, on dense and sparse books."""

    SCALES = {"polymarket:a": 3, "polymarket:é\"\\": 4, "kalshi:b": 2, "kalshi:fine": 6}

    def __init__(self, seed, initial, cuts=400):
        self.rng = random.Random(seed)
        self.initial = {**initial, "groups": [event_file.NEUTRAL_ID], "max_entry_bytes": str(LIMIT),
                        "max_queue_bytes": str(LIMIT * 4), "plans": [
            {"instrument": instrument, "orientation": orientation, "lane": "lane-" + instrument[0],
             "venue": instrument.split(":")[0], "price_scale": str(scale), "quantity_scale": "6"}
            for instrument, scale in sorted(self.SCALES.items()) for orientation in ("outcome", "complement")]}
        self.pins = self.initial["pins"] + [{"derivative_address": "other", "receipt_sha256": "f" * 64}]
        self.books = {(p["instrument"], p["orientation"]): [0, None, int(p["price_scale"])] for p in self.initial["plans"]}
        self.clock, self.risk = 1_797_000_000_000_000_000, 0
        self.entries = [self.entry(0, "initial", self.initial)]
        for sequence in range(1, cuts + 1):
            self.entries.append(self.cut(sequence))
        decoder = Decoder(event_file.NEUTRAL_ID, event_file.NEUTRAL_ID, self.initial, LIMIT)
        for fields in self.entries:
            decoder.apply(dict(fields))
        self.entries.append(self.entry(cuts + 1, "terminal", {
            "books_sha256": books_sha256(decoder.books), "cuts": str(cuts), "risk_cuts": str(self.risk + 3)}))

    @staticmethod
    def entry(sequence, kind, body, **sections):
        record = {"version": "4", "run_id": event_file.NEUTRAL_ID, "attempt_id": event_file.NEUTRAL_ID,
                  "sequence": str(sequence), "kind": kind, "body": body}
        return {b"record": compact(record), **{k.encode(): compact(v) for k, v in sections.items()}}

    def time(self):
        self.clock += self.rng.choice((0, 0, 1, 5_000_000))
        return str(self.clock - self.rng.choice((0, 0, 10**9)))

    def address(self):
        return {"canonical_seq": str(self.rng.randrange(10**6)), "delivery_index": str(self.rng.randrange(2**63)),
                "event_index": str(self.rng.choice((0, 1, 1023, 1024, 2**63 - 1))), "lane": self.rng.choice(("lane-p", "läne"))}

    def reference(self):
        return {"address": self.address(), "order_ns": self.time(), "pin": self.rng.choice(self.pins), "visible_ns": self.time()}

    def venue_time(self):
        rng = self.rng
        return rng.choice((None, {"event_kind": rng.choice((None, "matched")), "event_ns": rng.choice((None, self.time())),
                                  "event_resolution": rng.choice((None, "ms")), "sent_ns": rng.choice((None, self.time()))}))

    def number(self, atoms, scale, unit):
        return {"atoms": str(atoms), "scale": str(scale), "unit": unit}

    def operation(self, key, book):
        rng, (_, sides, scale) = self.rng, book
        side = rng.choice(("bid", "ask"))
        levels = sides[side]
        price = rng.choice(sorted(levels)) if levels and rng.random() < 0.6 else rng.choice(
            (0, 10**scale, rng.randrange(10**scale + 1), rng.randrange(10**scale + 1)))
        held = levels.get(price, 0)
        kind = rng.choice(("set", "set", "delete", "increase", "decrease") if held else ("set", "delete", "increase"))
        amount = rng.choice((0, held, held // 2)) if kind == "decrease" else rng.choice((0, 1, 7, rng.randrange(1, 10**9), 2**40))
        new = {"set": amount, "delete": 0, "increase": held + amount, "decrease": held - amount}[kind]
        if new:
            levels[price] = new
        else:
            levels.pop(price, None)
        change = {"kind": kind} if kind == "delete" else {"kind": kind, "value": self.number(amount, 6, "contracts")}
        return {"instrument": key[0], "orientation": key[1], "side": side, "change": change,
                "price": self.number(price, scale, "quote_per_contract"),
                "book_hash": rng.choice((None, {"algorithm": "sha1", "digest": "%040x" % rng.randrange(4)}))}

    def transition(self, key):
        rng, book = self.rng, self.books[key]
        roll, invalid = rng.random(), False
        if book[1] is not None and roll < 0.8:
            decision = {"kind": "operations", "operations": [self.operation(key, book) for _ in range(rng.choice((0, 1, 1, 1, 6)))]}
        elif roll < 0.92:
            pick = lambda: {p: rng.randrange(1, 10**9) for p in rng.sample(range(10**book[2] + 1), rng.choice((0, 1, 5, 40)))}
            book[1] = {"bid": pick(), "ask": pick()}
            decision = {"kind": "snapshot", **{name: [[str(p), str(q)] for p, q in sorted(book[1][side].items())]
                                              for name, side in (("bids", "bid"), ("asks", "ask"))}}
        else:
            book[1], invalid = None, True
            decision = {"kind": "invalidation", "reason": rng.choice(
                ({"kind": "connection_closed"}, {"kind": "gap", "detail": {"from": [1, "ü}"], "to": None}}))}
        book[0] += 1
        dependency = rng.choice((None, {"anchor": self.reference(), "epoch": rng.choice((None, "one")), "through": self.reference()}))
        return {"key": {"instrument": key[0], "orientation": key[1]}, "previous_revision": str(book[0] - 1),
                "revision": str(book[0]), "decision": decision}, dependency

    def observation(self):
        rng = self.rng
        instrument, orientation = rng.choice(sorted(self.books) + [("unplanned:x", "outcome")])
        base = {"instrument": instrument, "orientation": orientation, "venue_time": self.venue_time()}
        price = lambda: self.number(rng.randrange(1000), rng.choice((2, 3, 4, 6)), "quote_per_contract")
        quantity = lambda: self.number(rng.randrange(2**50), rng.choice((0, 6)), "contracts")
        kind = rng.choice(("trade", "full", "delta"))
        if kind == "trade":
            event = {"kind": "trade", "value": {**base, "aggressor": rng.choice((None, "bid", "ask")), "price": price(), "quantity": quantity()}}
        elif kind == "full":
            levels = lambda: [{"price": price(), "quantity": quantity()} for _ in range(rng.randrange(4))]
            event = {"kind": "book", "value": {"kind": "full", "value": {
                **base, "bids": levels(), "asks": levels(), "source_observed_ns": rng.choice((None, self.time())),
                "snapshot_hash": rng.choice((None, {"algorithm": "sha1", "digest": "ab"}))}}}
        else:
            operation = self.operation((instrument, orientation), [0, {"bid": {}, "ask": {}}, 3])
            event = {"kind": "book", "value": {"kind": "delta", "value": {**operation, **base}}}
        return {"disposition": rng.choice(("observed", "applied", "duplicate", "not_authority", "invalidated")),
                "event": event, "reference": self.reference()}

    def cut(self, sequence):
        rng = self.rng
        self.risk += rng.choice((1, 1, 4))
        pin = rng.choice(self.pins)
        origin = ({"kind": "window", "pin": pin, "start_ns": self.time(), "end_ns": self.time()} if rng.random() < 0.05 else
                  {"kind": "group", "pin": pin, "first": self.address(), "last": self.address(), "visible_ns": self.time()})
        rows = [self.transition(key) for key in rng.sample(sorted(self.books), rng.choice((0, 1, 1, 2, 8)))]
        events = {"market_events": [self.observation() for _ in range(rng.choice((0, 0, 1, 3)))]}
        if rng.random() < 0.05:
            events["control_events"] = [{"kind": "status", "n": 1.5, "text": "é\n"}]
        return self.entry(sequence, "cut", {"book_transitions": [t for t, _ in rows], "origin": origin,
                                            "risk_sequence": str(self.risk)},
                          events=events, deps=[d for _, d in rows])


def refusal(call):
    try:
        return call()
    except (ProtocolError, IndexError, KeyError) as error:
        return type(error).__name__, str(error) if type(error) is ProtocolError else ""


def seen(cut, rng):
    """Everything a strategy can read during one hook, key order included."""
    row = [cut.sequence, cut.risk_sequence, cut.kind, type(cut.body).__name__]
    row.append(json.dumps(cut.body, default=dict))
    row += [refusal(lambda: json.dumps(cut.body.get(name))) for name in ("market_events", "control_events")]
    for key in sorted(cut.books):
        book = cut.books[key]
        row.append((key, book.revision, book.validity, book.best_bid(), book.best_ask(), book.bids, book.asks, repr(book)))
        row.append(json.dumps([book.as_of, book.reason, refusal(lambda: book.dependency)], default=dict))
        for side in ("bid", "ask"):
            price, atoms = rng.choice((0, 5, 99, 500, 10**4, 10**6, 10**6 + 1, 10**7)), rng.choice((0, 1, 10**6, 10**9, 2**70))
            row += [book.levels(side, n) for n in (0, 1, 2, 7, 10**30)]
            levels = book.levels(side)
            row += [levels, book.reach(side, atoms), refusal(lambda: book.quantity(side, price))]
            row += [book.quantity(side, p) for p, _ in levels[:3]]
        row += [refusal(lambda: book.levels("both")), refusal(lambda: book.levels("bid", -1)), refusal(lambda: book.levels("bid", True))]
    return row


@unittest.skipIf(cut_file.native is None, "native decoder not installed: replay/native/build.py")
class CutFileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as directory:
            cls.initial = json.loads(json.dumps(drive("bundle_coverage", Path(directory))[0].initial))

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.cuts = self.root / "cuts"
        context = patch.dict(os.environ, {cut_file.DIRECTORY: str(self.cuts)})
        context.start()
        self.addCleanup(context.stop)

    def package(self, seed=1, change=None, name="package", line=bytes, **kwargs):
        tape = Tape(seed, self.initial, **kwargs)
        if change:
            change(tape.entries)
        return self.root / name, write_event_file(self.root / name, tape.entries, tape.initial, line=line)

    def read(self, package, receipt, sections=SECTIONS[-1], *, plain=False):
        rng = random.Random(9)
        source = event_file.cuts if plain else cut_file.cuts
        return [seen(cut, rng) for cut in source(package, receipt, LIMIT, sections)]

    def file(self, receipt):
        return self.cuts / (receipt["logical"]["sha256"] + cut_file.SUFFIX)

    def test_every_readable_value_equals_the_plain_decoders(self):
        for seed in range(6):
            package, receipt = self.package(seed, name=f"p{seed}")
            for sections in SECTIONS:
                with self.subTest(seed=seed, sections=sorted(sections)):
                    expected = self.read(package, receipt, sections, plain=True)
                    self.assertEqual(self.read(package, receipt, sections), expected)
                    self.assertEqual(len(expected), receipt["entries"])
            self.assertTrue(self.file(receipt).is_file())

    def test_every_strategy_writes_the_same_run(self):
        for name, *_ in CASES:
            with self.subTest(strategy=name):
                case = test_event_file.EventFileTests()
                case.root = self.root / name
                (case.root / "harness").mkdir(parents=True)
                h, captured, config, _ = drive(name, case.root / "harness")
                package = case.root / "package"
                receipt = write_event_file(package, captured, h.initial)
                (package / "context").symlink_to(case.root / "harness/context")
                config = {**json.loads(json.dumps(config)), "snapshot_directory": "context"}
                with redirect_stderr(io.StringIO()):
                    case.run_in(package, case.root / "native", name, config)
                # These two harnesses send shapes the publisher never writes: the fallback must take them.
                self.assertEqual(self.file(receipt).is_file(), name not in ("bundle_coverage", "hedged_maker"))
                with patch.dict(os.environ, {cut_file.DIRECTORY: ""}):
                    case.run_in(package, case.root / "plain", name, config)
                self.assertEqual(tree(case.root / "native"), tree(case.root / "plain"))

    def test_what_the_native_code_cannot_represent_uses_the_plain_decoder(self):
        def spaced(entries):
            entries[3][b"events"] = b" " + entries[3][b"events"]

        def unknown(entries):
            record = json.loads(entries[3][b"record"])
            record["body"]["origin"] = {**record["body"]["origin"], "pin": {"derivative_address": "a", "receipt_sha256": "b", "more": 1}}
            entries[3][b"record"] = compact(record)
        def beyond_64_bits(entries):
            record = json.loads(entries[3][b"record"])
            address = {"canonical_seq": "1", "delivery_index": "1", "event_index": str(2**64), "lane": "l"}
            record["body"]["origin"] = {"kind": "group", "pin": self.initial["pins"][0], "visible_ns": "5",
                                        "first": address, "last": address}
            entries[3][b"record"] = compact(record)
        for name, change in (("spaced", spaced), ("unknown field", unknown), ("beyond 64 bits", beyond_64_bits)):
            with self.subTest(name), redirect_stderr(io.StringIO()) as said:
                package, receipt = self.package(change=change, name=name)
                self.assertEqual(self.read(package, receipt), self.read(package, receipt, plain=True))
                self.assertIn("using the plain decoder", said.getvalue())
                self.assertEqual([p.suffix for p in self.cuts.iterdir() if p.suffix != ".lock"], [])

    def test_a_damaged_or_foreign_cut_file_is_rebuilt_before_the_first_cut(self):
        package, receipt = self.package()
        expected = self.read(package, receipt)
        path = self.file(receipt)
        good = path.read_bytes()
        other, foreign = self.package(2, name="other")
        self.read(other, foreign)
        wrong = self.file(foreign).read_bytes()
        for name, data in (("empty", b""), ("short", good[:50]), ("truncated", good[:-1]), ("foreign", wrong),
                           ("flipped", good[:900] + bytes([good[900] ^ 1]) + good[901:]), ("version", b"CUTFILE1" + good[8:])):
            with self.subTest(name), redirect_stderr(io.StringIO()) as said:
                path.write_bytes(data)
                self.assertEqual(self.read(package, receipt), expected)
                self.assertIn("deleting it", said.getvalue())
                self.assertEqual(path.read_bytes(), good)

    def test_a_damaged_event_file_never_reaches_the_terminal(self):
        package, receipt = self.package()
        for built in (False, True):   # without a cut file, and with a good one from before
            if built:
                self.read(package, receipt)
            stream = package / event_file.STREAM_NAME
            good = stream.read_bytes()
            stream.write_bytes(good[:200] + bytes([good[200] ^ 1]) + good[201:])
            with self.subTest(built=built), redirect_stderr(io.StringIO()), self.assertRaises(Exception):
                self.read(package, receipt)
            stream.write_bytes(good)

    def test_a_strategy_that_changes_a_shared_object_is_caught(self):
        package, receipt = self.package()
        self.read(package, receipt)

        def keys(cut):
            return [t["key"] for t in cut.body.get("book_transitions", ())]

        def prices(cut):
            return [o["price"] for t in cut.body.get("book_transitions", ()) for o in t["decision"].get("operations", ())
                    if int(o["price"]["scale"]) < 5]

        def pins(cut):
            return [cut.body["origin"]["pin"]] if cut.kind == "cut" else []
        for find in (keys, prices, pins):
            with self.subTest(find.__name__), self.assertRaisesRegex(ValueError, "changed an object"):
                done = False
                for cut in cut_file.cuts(package, receipt, LIMIT):
                    for shared in [] if done else find(cut)[:1]:
                        shared["extra"], done = 1, True

    def test_trimming_keeps_the_most_recent_and_an_open_run_finishes(self):
        packages = [self.package(seed, name=f"p{seed}", cuts=40) for seed in range(3)]
        for age, (package, receipt) in enumerate(packages):
            self.read(package, receipt)
            path = self.file(receipt)
            os.utime(path, (1000 + age, 1000 + age))
        running = cut_file.cuts(*packages[2], LIMIT)
        next(running)
        os.utime(path, (1002, 1002))
        cut_file.trim(self.cuts, path.stat().st_size)
        self.assertEqual([p.name for p in self.cuts.glob("*" + cut_file.SUFFIX)], [path.name])
        cut_file.trim(self.cuts, 0)
        self.assertEqual(list(self.cuts.glob("*" + cut_file.SUFFIX)), [])
        self.assertEqual(sum(1 for _ in running), packages[2][1]["entries"] - 1)


if __name__ == "__main__":
    unittest.main()
