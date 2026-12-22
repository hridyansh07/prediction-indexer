"""The whole evaluation order, offline: packages first, then the frozen protocol, then the runs."""

import hashlib
import io
import json
import shutil
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from replay.fees.artifacts import build_catalog
from replay.fees.schedules import Catalog
from replay.pool import code as codes
from replay.pool.__main__ import _groups, main as pool
from replay.pool.build import needs
from replay.streams.protocol import ProtocolError
from replay.strategies.hedged_maker import contract, evaluate as ev, protocol
from replay.tests import test_pool
from replay.tests.test_event_file import drive, tree, write_event_file

EXAMPLE = Path(__file__).resolve().parents[2] / "configs/corpus/hedged-maker.example.json"


class ExampleTests(unittest.TestCase):
    def setUp(self):
        self.spec = json.loads(EXAMPLE.read_bytes())

    def test_the_example_is_complete_except_for_the_protocol_hash(self):
        coverage, maker = self.spec["groups"]
        self.assertEqual(coverage["factory"], "replay.strategies.bundle_coverage:build")
        self.assertEqual(maker["config"][protocol.PIN], "<PROTOCOL_SHA256>")
        group = protocol.maker_group(self.spec)
        self.assertNotIn(protocol.PIN, group["config"])
        series = group["config"]["orders"]["fractional_series"]
        self.assertEqual((len(series), series), (13, sorted(series)))
        # Neither group needs extra time points, so both read one event package.
        self.assertEqual(needs(_groups(self.spec, ())), ([], []))

    def test_a_changed_group_is_refused(self):
        for change in ({"snapshot_sha256": "1" * 64}, {"snapshot_directory": "/tmp"}, {"extra": 1}):
            spec = json.loads(EXAMPLE.read_bytes())
            spec["groups"][1]["config"].update(change)
            with self.subTest(change), self.assertRaises(ProtocolError):
                protocol.maker_group(spec)
        with self.assertRaisesRegex(ProtocolError, "exactly one"):
            protocol.maker_group({**self.spec, "groups": self.spec["groups"][:1]})


class ChainTests(unittest.TestCase):
    """One synthetic game through the pool's real HTTP server and job processes."""

    for _name in "setUp open close client worker submit claim wait deliver_package states".split():
        locals()[_name] = getattr(test_pool.PoolTests, _name)

    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory()
        cls.addClassCleanup(scratch.cleanup)
        root = Path(scratch.name).resolve()
        cls.code = test_pool.working_tree_code()
        h, captured, _, output = drive("hedged_maker", root)
        cls.streamed, cls.base = tree(output), root / "package"
        write_event_file(cls.base, captured, h.initial)
        shutil.copytree(root / "context", cls.base / "context")
        catalog = build_catalog(cls.base / "fees", Catalog.build(()), {})
        cls.catalog, cls.blocks = catalog.name, {}
        cls.bundle, cls.event = h.snapshot["config"]["bundle_id"], h.strategy.inputs.event
        cls.games = {cls.event: ev.Game(cls.event, "s", datetime(2026, 12, 19, 17, tzinfo=UTC), "development")}
        cls.bundles = {cls.bundle: cls.event}

    def run_group(self, spec, name, copy):
        """Submit one group of a spec, run it on a worker and fetch the result."""
        reply = self.submit(groups=_groups(spec, [name]))
        if reply["builds"]:
            self.deliver_package(self.client("builder"))
            self.wait(lambda: "queued" in self.states().get(name, ()))
        self.worker("one").work(until_idle=True)
        self.wait(lambda: self.states().get(name) == ["done"])
        token = self.root / "token"
        token.write_text(test_pool.TOKEN.hex())
        token.chmod(0o600)
        with patch("sys.stdout", io.StringIO()):
            self.assertEqual(pool(["fetch", f"http://127.0.0.1:{self.port}", "--token", str(token),
                                   reply["submission"], str(copy)]), 0)
        return reply

    def freeze(self, spec, copy, out, *, bundles=None):
        return protocol.freeze(spec, copy, self.games, bundles or self.bundles, out,
                               split_sha256=ev.THRESHOLDS.split_sha256, versions=(1, test_pool.semantics.REPLAY_SEMANTICS_VERSION),
                               code=("c" * 40, hashlib.sha256(self.code).hexdigest()))

    def test_packages_then_protocol_then_runs_then_evaluation(self):
        spec = protocol.with_bundles(json.loads(EXAMPLE.read_bytes()), self.bundles)
        first = self.run_group(spec, "coverage", self.root / "packages")
        self.assertEqual(first["builds"], 1)
        pin = self.freeze(spec, self.root / "packages", self.root / "frozen")
        self.assertEqual(self.freeze(spec, self.root / "packages", self.root / "again"), pin)
        stored = self.root / "pool/packages"
        self.assertEqual(self.freeze(spec, stored, self.root / "third"), pin)
        built, = stored.iterdir()
        manifest = json.loads((built / "package.json").read_bytes()) | dict(build_key="0" * 64)
        other = self.root / "two"
        shutil.copytree(stored, other)
        payload = test_pool.canonical(manifest) + b"\n"
        rebuilt = other / hashlib.sha256(payload).hexdigest()
        shutil.copytree(built, rebuilt)
        (rebuilt / "package.json").write_bytes(payload)
        with self.assertRaisesRegex(ProtocolError, "more than one event package"):
            self.freeze(spec, other, self.root / "no")
        with self.assertRaisesRegex(ProtocolError, "1 games have no event package: other"):
            self.freeze(spec, self.root / "packages", self.root / "no", bundles={**self.bundles, "other": "event"})
        with self.assertRaisesRegex(ProtocolError, "not the split's event"):
            self.freeze(spec, self.root / "packages", self.root / "no", bundles={self.bundle: "event"})
        self.assertFalse((self.root / "no").exists())

        frozen = json.loads((self.root / "frozen/spec-development.json").read_bytes())
        self.assertEqual(frozen["bundles"], {"only": [self.bundle], "exclude": None})
        self.assertEqual(json.loads((self.root / "frozen/spec-held_out.json").read_bytes())["bundles"]["only"], [])
        copy = self.root / "results-copy"
        second = self.run_group(frozen, "maker", copy)
        self.assertEqual((second["builds"], second["reused_results"]), (0, 0))  # the packages were reused
        value, read = protocol.read_protocol(self.root / "frozen/protocol.json")
        self.assertEqual(read, pin)
        row, = json.loads((copy / "submission.json").read_bytes())
        self.assertEqual(row["package"], value["packages"][self.event])

        def collect(out, protocol_value=value, block="development"):
            return protocol.collect(protocol_value, pin, copy, self.games, self.bundles, block, self.root / out)
        self.assertEqual(collect("evaluation"), 1)
        produced = tree(self.root / "evaluation/results" / self.bundle)
        self.assertEqual(len(produced), 2 * len(contract.RUNS))
        for name, payload in produced.items():
            if name.endswith(".zst"):  # the pool wrote the tape's rows; only the protocol pin differs
                self.assertEqual(payload, self.streamed[name])
        report = self.evaluate()
        self.assertEqual((report["protocol_sha256"], report["games"], report["eligible_games"]), (pin, 1, 1))
        self.assertEqual({d["verdict"] for d in report["directions"].values()} - {"insufficient", "no_go"}, set())

        for change, message in ((dict(code_sha256="0" * 64), "other code"), (dict(strategy_version=2), "other versions"),
                                (dict(packages={self.event: "0" * 64}), "another event package"),
                                (dict(group={**value["group"], "name": "x"}), "not the frozen configuration")):
            with self.subTest(message), self.assertRaisesRegex(ProtocolError, message):
                collect("refused", {**value, **change})
        damaged = next((copy / "results").rglob("maker.ndjson.zst"))
        damaged.write_bytes(damaged.read_bytes() + b"x")
        with self.assertRaisesRegex(ProtocolError, "damaged"):
            collect("refused")
        (copy / "submission.json").write_text(json.dumps([{**row, "state": "failed"}]))
        with self.assertRaisesRegex(ProtocolError, "1 games have no finished result"):
            collect("refused")
        self.assertFalse((self.root / "refused").exists())

    def evaluate(self):
        arguments = ["--split", "split", "--block", "development", "--results", str(self.root / "evaluation/results"),
                     "--protocol", str(self.root / "frozen/protocol.json"),
                     "--snapshots", str(self.root / "evaluation/snapshots.json")]
        with patch.object(ev, "load_split", lambda path: self.games), \
                patch("sys.stdout", io.TextIOWrapper(io.BytesIO())) as out:
            ev.main(arguments)
            return json.loads(out.buffer.getvalue())

    def test_roster_reads_both_blocks_and_leaves_unfinished_games_out(self):
        def game(name, start):
            return dict(bundle="b" + name, event=name, sport="s", start=start, parts=[], venues={}, first="", last="")
        value = dict(status="", rule="", cutoff="2026-12-20T12:00:00Z", index_sha256="",
                     development=[game("a", "2026-12-20T11:59:59Z")], held_out=[game("b", "2026-12-20T12:00:00Z")],
                     excluded_unfinished=[game("c", "2026-12-21T16:00:00Z")])
        path = self.root / "split.json"
        path.write_text(json.dumps(value))
        games, bundles = protocol.load_roster(path, expected_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        self.assertEqual((sorted(games), bundles), (["a", "b"], {"ba": "a", "bb": "b"}))
        with self.assertRaisesRegex(ProtocolError, "SHA-256"):
            protocol.load_roster(path)


if __name__ == "__main__":
    unittest.main()
