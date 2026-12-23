"""Event files: every shipped strategy, offline, against the stream-delivered output."""

import copy
import hashlib
import io
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from encoder import CodecError, encode_stream
from replay import event_file, supervisor
from replay.economic_sdk.completed_reader import read_completed
from replay.strategies import load_entrypoint
from replay.streams.protocol import ProtocolError
from replay.tests.economic_scenarios import M, ladder, v2_policy
from replay.tests.test_strategy_packages import CASES

NEUTRAL = event_file.NEUTRAL_ID


def compact(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def write_event_file(directory, captured, initial, *, line=lambda text: compact(json.loads(text))):
    """What replay-event-file writes, from fields a harness delivered."""
    lines = []
    for number, fields in enumerate(captured):
        record = json.loads(fields[b"record"])
        record.update(run_id=NEUTRAL, attempt_id=NEUTRAL)
        if number == 0:
            record["body"]["groups"] = [NEUTRAL]
        lines += [line(compact(record)), *(line(fields.get(name, b"null")) for name in (b"events", b"deps"))]
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / event_file.STREAM_NAME).open("wb") as sink:
        result = encode_stream(io.BytesIO(b"".join(line + b"\n" for line in lines)), sink)
    receipt = {"event_file_version": 1, "wire_version": "4", "identity": NEUTRAL,
               "initial": {**initial, "groups": [NEUTRAL]}, "entries": len(captured),
               "logical": vars(result.logical), "stored": vars(result.stored), "compression": {}}
    (directory / event_file.RECEIPT_NAME).write_text(json.dumps(receipt))
    return receipt


def drive(name, root, **kwargs):
    """One package's small deterministic tape, recording every entry the decoder saw."""
    harness_class = next(case[1] for case in CASES if case[0] == name)
    if name.endswith("implication_cover"):
        kwargs["mode"] = "same_venue" if name.startswith("same_venue") else "cross_venue"
    elif name == "same_venue_complement":
        kwargs["known"] = True
    elif name == "market_profile":
        kwargs["mixed"] = True
    captured = []
    from replay.streams.protocol import Decoder
    original = Decoder.apply

    def record(decoder, data):
        captured.append(dict(data) if type(data) is dict else {b"record": data})
        return original(decoder, data)

    with patch.object(Decoder, "apply", record):
        h = harness_class(root, **kwargs)
        if name in ("bundle_coverage", "same_venue_complement", "same_venue_multi_market", "market_profile"):
            h.window()   # populate() opens its own
        if name == "bundle_coverage":
            h.group(11, trades=("observed", "duplicate")); h.group(14, h.initial["plans"][:1])
        elif name == "same_venue_complement":
            h.quote(12, 0); h.quote(12, 1)
        elif name == "same_venue_multi_market":
            h.kalshi_ask(12, "series", "outcome", (45, 3), (50, 10)); h.kalshi_ask(12, "beta", "outcome", (50, 5))
        elif name == "market_profile":
            ladder(h, 12, "polymarket:123", bids=((400, 2 * M),), asks=((450, M),))
            ladder(h, 19, "polymarket:123", why={"kind": "connection_closed"})
        else:
            h.populate()
        h.finish()
    config = next(getattr(h, a) for a in ("complement_config", "cross_config", "multi_config") if hasattr(h, a)) \
        if name not in ("bundle_coverage", "market_profile") else h.cfg
    if name == "market_profile":
        config = {**h.cfg, "policy": h.profile.policy}
    return h, captured, config, (h.profile_output if name == "market_profile" else h.output)


def tree(directory):
    return {p.relative_to(directory).as_posix(): p.read_bytes() for p in sorted(directory.rglob("*")) if p.is_file()}


class EventFileTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

    def build(self, name="same_venue_complement", root=None, **kwargs):
        root = root or self.root / "harness"
        root.mkdir(parents=True, exist_ok=True)
        h, captured, config, output = drive(name, root, **kwargs)
        package = self.root / ("package-" + name)
        write_event_file(package, captured, h.initial)
        shutil.copytree(root / "context", package / "context")
        config = json.loads(json.dumps(config))
        config["snapshot_directory"] = "context"
        return package, config, output, root

    def run_in(self, package, run_root, name, config, **kwargs):
        previous = os.getcwd()
        os.chdir(package)
        try:
            return event_file.run(".", run_root, group="g", factory=f"replay.strategies.{name}:build",
                                  revision="1.1", config=config, **kwargs)
        finally:
            os.chdir(previous)

    def test_every_strategy_writes_the_streams_bytes_and_every_reader_accepts_the_run(self):
        for name, *_ in CASES:
            with self.subTest(strategy=name):
                package, config, streamed, _ = self.build(name, self.root / name)
                success = self.run_in(package, self.root / ("run-" + name), name, config)
                run = self.root / ("run-" + name)
                filed = tree(run / success["outputs"]["g"])
                expected = tree(streamed)
                # The receipt names the run; it must be the only difference.
                self.assertEqual(json.loads(filed.pop("content_receipt.json"))["semantic_sha256"],
                                 json.loads(expected.pop("content_receipt.json"))["semantic_sha256"])
                self.assertEqual(filed, expected)
                self.assertEqual(supervisor.read_success(run), success)
                previous = os.getcwd(); os.chdir(package)
                try:
                    reader = load_entrypoint(f"replay.strategies.{name}:read_completed")
                    fast = read_completed(run, "g", reader=reader)
                    self.assertEqual(fast["receipt"], read_completed(run, "g", reader=reader, deep=True)["receipt"])
                finally:
                    os.chdir(previous)

    def test_two_machines_write_identical_runs(self):
        package, config, _, _ = self.build()
        moved = self.root / "elsewhere" / "cache"
        shutil.copytree(package, moved)
        for directory, run in ((package, "a"), (moved, "b")):
            self.run_in(directory, self.root / run, "same_venue_complement", config)
        self.assertEqual(tree(self.root / "a"), tree(self.root / "b"))

    def test_damaged_or_foreign_files_never_reach_success(self):
        package, config, _, _ = self.build()
        stream, receipt = package / event_file.STREAM_NAME, package / event_file.RECEIPT_NAME
        good, document = stream.read_bytes(), json.loads(receipt.read_bytes())
        event_file.verify_stored(package)

        def fails(label, error=(ProtocolError, CodecError)):
            run = self.root / ("run-" + label)
            with self.subTest(label), self.assertRaises(error):
                self.run_in(package, run, "same_venue_complement", config)
            self.assertFalse((run / "SUCCESS.json").exists())

        for label, data in (("truncated", good[:-9]), ("trailing", good + b"x"),
                            ("flipped", good[:40] + bytes([good[40] ^ 1]) + good[41:])):
            stream.write_bytes(data)
            with self.assertRaises(ProtocolError):
                event_file.verify_stored(package)
            fails(label)
        stream.write_bytes(good)
        for label, change in (("wrong-count", {"entries": document["entries"] + 1}),
                              ("old-format", {"wire_version": "3"}), ("unknown-field", {"extra": 1}),
                              ("other-plan", {"initial": {**document["initial"], "end_ns": "41"}})):
            receipt.write_text(json.dumps({**document, **change}))
            fails(label, ProtocolError)
        receipt.write_text(json.dumps({**document, "wire_version": "3"}))
        with self.assertRaisesRegex(ProtocolError, "rebuild the event file"):
            event_file.read_receipt(package)

    def test_uncovered_time_shift_is_refused_instead_of_silently_wrong(self):
        package, config, _, _ = self.build(policy=v2_policy())
        config["policy"]["controls"] = [{"kind": "time_shift", "shift_ns": ["5"]}]
        with self.assertRaisesRegex(ProtocolError, "retention does not cover"):
            self.run_in(package, self.root / "run", "same_venue_complement", config)

    def test_edited_run_evidence_is_rejected(self):
        package, config, _, _ = self.build()
        success = self.run_in(package, self.root / "run", "same_venue_complement", config)
        run, attempt = self.root / "run", success["attempt"]
        for path, change in (("SUCCESS.json", {"terminal": success["terminal"] + 1}),
                             (f"{attempt}/g/complete.json", {"group": "other"}),
                             ("run.json", {"event_file": {"logical_sha256": "0" * 64, "entries": success["terminal"]}})):
            original = (run / path).read_bytes()
            (run / path).write_text(json.dumps({**json.loads(original), **change}))
            with self.subTest(path), self.assertRaises(ProtocolError):
                supervisor.read_success(run)
            (run / path).write_bytes(original)
        self.assertEqual(supervisor.read_success(run), success)


if __name__ == "__main__":
    unittest.main()
