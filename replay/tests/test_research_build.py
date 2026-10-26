import contextlib
import copy
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from replay.research import build as builder
from replay.research import overlays, realism
from replay.research.__main__ import main
from replay.research.config import load
from replay.research.files import Files
from replay.research.inputs import discover
from replay.research.jsonio import ResearchError, dumps, file_identity, read_json
from replay.tests.research_fixtures import (ATTEMPT, KALSHI, BOOKS, add_execution_evidence, corpus_result,
                                            many_fill_episodes)

CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "research.json"
CONFIG = load(CONFIG_PATH)
OK, BARE, NOPROF, LOOSE = ("bundle_" + c * 24 for c in "1234")
PROBES, OTHER = ("bundle_" + c * 24 for c in "56")
LIMIT = 1 << 30


def pack_reader(base, bundle):
    """The strict reader over an event pack: its manifest selects and verifies every file."""
    directory = Path(base) / "events" / bundle
    return Files(directory, read_json(directory / "manifest.json"))


def build_quiet(keys, out, **kwargs):
    kwargs.setdefault("results_root", Path(keys[0]).parent)
    return builder.build(keys, out, CONFIG, config_bytes=CONFIG_PATH.read_bytes(), log=lambda line: None, **kwargs)


class BuildTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cls.key = cls.root / "results" / "aaaaaaaaaaaaaaaa"
        cls.key.mkdir(parents=True)
        corpus_result(cls.key, OK)
        corpus_result(cls.key, BARE, context=False)
        corpus_result(cls.key, NOPROF, excluded=("profile",), groups=("cross",))
        corpus_result(cls.key, LOOSE, commit=False)
        cls.out = cls.root / "out"
        cls.version, cls.failures = cls.build(cls.out)
        cls.base = cls.out / cls.version

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    @classmethod
    def build(cls, out):
        return build_quiet([cls.key], out, results_root=cls.root / "results")

    def test_pointer_and_manifest_identities(self):
        self.assertEqual(self.failures, [])
        pointer = read_json(self.out / "current.json")
        self.assertEqual(pointer["version"], self.version)
        manifest_path = self.out / pointer["manifest_key"]
        self.assertEqual(file_identity(manifest_path), {"sha256": pointer["manifest_sha256"],
                                                        "byte_length": pointer["manifest_byte_length"]})
        manifest = read_json(manifest_path)
        self.assertEqual(sorted(manifest["files"]), ["events.json", "verify.json"])
        for name, ident in manifest["files"].items():
            self.assertEqual(file_identity(self.base / name), ident, name)
        self.assertEqual(sorted(manifest["events"]), sorted([BARE, OK]))
        for bundle, entry in manifest["events"].items():
            pack_manifest = self.base / entry["pack"]
            self.assertEqual(file_identity(pack_manifest), {k: entry[k] for k in ("sha256", "byte_length")})
            pack = read_json(pack_manifest)
            self.assertEqual(pack["pack_version"], builder.PACK_VERSION)
            for name, ident in pack["files"].items():
                self.assertTrue(name.endswith(".zst"), name)
                self.assertEqual(file_identity(pack_manifest.parent / name), ident["stored"], name)
                self.assertEqual(set(ident["logical"]), {"sha256", "byte_length", "records"})
        self.assertEqual(len(manifest["version"]), 16)

    def test_every_pack_file_decodes_to_its_declared_identity(self):
        pack = read_json(self.base / "events" / OK / "manifest.json")
        self.assertEqual(sorted(pack["files"]), ["availability.json.zst", "game.json.zst", "overlays/cross.json.zst"])
        files = pack_reader(self.base, OK)
        for name in ("availability.json", "game.json", "overlays/cross.json"):
            self.assertIsInstance(files.document(name, LIMIT), dict)

    def test_no_aggregate_or_series_output_is_written(self):
        names = {p.relative_to(self.base).as_posix() for p in self.base.rglob("*")}
        for forbidden in ("overview.json", "volatility.json", "summary.json", "viability.md"):
            self.assertFalse([n for n in names if n.split("/")[-1] == forbidden], forbidden)
        self.assertFalse([n for n in names if "tiles" in n.split("/")])
        self.assertFalse([n for n in names if n.endswith(".parquet")])
        pack = read_json(self.base / "events" / OK / "manifest.json")
        for key in ("overview", "tiles", "execution_realism"):
            self.assertNotIn(key, pack)

    def test_no_local_path_is_published(self):
        needle = str(self.root).encode()
        for path in self.base.rglob("*"):
            if path.is_file():
                self.assertNotIn(needle, path.read_bytes(), path)

    def test_pack_with_context_has_labels_and_twins(self):
        pack = read_json(self.base / "events" / OK / "manifest.json")
        self.assertEqual((pack["title"], pack["game"], pack["context"]), ("Cloud9 vs LYON", "league_of_legends", "ok"))
        self.assertEqual([b["label"] for b in pack["books"]],
                         ["series_moneyline · Cloud9", "series_moneyline · Cloud9", "series_moneyline · LYON"])
        self.assertEqual(pack["books"][0]["claim_id"], pack["books"][1]["claim_id"])
        # Status as the context snapshot recorded it; absent in the outcomes row means null.
        self.assertEqual([b["market_status"] for b in pack["books"]], ["determined", None, None])
        self.assertNotEqual(pack["books"][1]["claim_id"], pack["books"][2]["claim_id"])
        self.assertEqual(pack["lenses"]["cross"]["state"], "ok")
        self.assertEqual(pack["lenses"]["cross"]["episodes"], 4)
        self.assertEqual(pack["lenses"]["cross"]["overlay"], "overlays/cross.json.zst")
        self.assertEqual(pack["lenses"]["complement"], {"label": "Same-venue complement", "state": "not_run"})
        self.assertEqual(pack["unmapped_groups"], ["coverage"])
        self.assertEqual(pack["game_state"]["state"], "no_source")
        self.assertEqual(pack["game_state"]["windows"], "provisional")
        self.assertEqual(pack["game_state"]["file"], "game.json.zst")
        availability = pack_reader(self.base, OK).document("availability.json", LIMIT)
        self.assertEqual([len(b["intervals"]) for b in availability["books"]], [2, 0, 0])
        self.assertEqual(availability["books"][0]["intervals"][1]["reason"], "connection_closed")

    def test_degrade_path_without_context(self):
        pack = read_json(self.base / "events" / BARE / "manifest.json")
        self.assertEqual((pack["title"], pack["game"], pack["context"], pack["event_id"]), (BARE, None, "missing", None))
        self.assertEqual(pack["books"][0]["label"], KALSHI)
        self.assertTrue(all(b["claim_id"] is None and b["market_status"] is None for b in pack["books"]))

    def test_transitions_reference_is_the_committed_file_with_its_identities(self):
        pack = read_json(self.base / "events" / OK / "manifest.json")
        relative = f"aaaaaaaaaaaaaaaa/{OK}/run/{ATTEMPT}/profile/output/transitions.ndjson.zst"
        self.assertEqual(pack["transitions"]["path"], relative)
        committed = self.root / "results" / relative
        profile = read_json(committed.parent / "manifest.json")["files"]["transitions.ndjson.zst"]
        self.assertEqual(pack["transitions"]["logical"], profile["logical"])
        self.assertEqual(pack["transitions"]["stored"], profile["stored"])
        self.assertEqual(set(pack["transitions"]["logical"]), {"sha256", "byte_length", "records"})
        receipt = read_json(self.root / "results" / "aaaaaaaaaaaaaaaa" / OK / "corpus_receipt.json")
        row = next(r for r in receipt["files"] if r["path"] == f"run/{ATTEMPT}/profile/output/transitions.ndjson.zst")
        self.assertEqual(pack["transitions"]["stored"], {"sha256": row["sha256"], "byte_length": row["byte_length"]})
        self.assertEqual(file_identity(committed), pack["transitions"]["stored"])
        self.assertEqual(pack["series_config"], {"max_buckets": CONFIG["overview_max_buckets"],
                                                 "tile_minutes": CONFIG["tile_minutes"]})

    def test_transitions_identity_must_match_the_corpus_receipt(self):
        events, _, _ = discover([self.key], CONFIG)
        event = next(e for e in events if e.bundle_id == OK)
        event.load()
        path = f"run/{ATTEMPT}/profile/output/transitions.ndjson.zst"
        for row in event.receipt["files"]:
            if row["path"] == path:
                row["sha256"] = "0" * 64
        with tempfile.TemporaryDirectory() as directory, self.assertRaisesRegex(ResearchError, "corpus receipt"):
            builder.build_pack(event, Path(directory) / "pack", CONFIG, None, results_root=self.root / "results")

    def test_events_index_lists_every_result(self):
        index = read_json(self.base / "events.json")
        rows = {r["bundle_id"]: r for r in index["events"]}
        self.assertEqual({b: (r["state"], r["pack"]) for b, r in rows.items()},
                         {OK: ("ok", "ok"), BARE: ("ok", "ok"), NOPROF: ("ok", "no_profile"),
                          LOOSE: ("uncommitted", None)})
        self.assertEqual(rows[NOPROF]["cross_state"], "ok")
        self.assertEqual(rows[NOPROF]["profile_state"], "excluded")
        self.assertEqual(rows[OK]["cross_episodes"], 4)
        self.assertEqual(rows[OK]["cross_headline"], 3)
        self.assertEqual(rows[OK]["cross_max_net"], 3.05)
        self.assertEqual(rows[OK]["capture_start_ns"], str(1_791_000_000 * 10 ** 9))
        self.assertEqual([lens["lens"] for lens in index["lenses"]], list(CONFIG["lenses"]))
        self.assertIn("events.json", read_json(self.base / "manifest.json")["files"])

    def test_verify_json(self):
        checks = read_json(self.base / "verify.json")["checks"]
        self.assertIn({"bundle_id": LOOSE, "check": "corpus_receipt", "pass": False,
                       "message": "no corpus_receipt.json"}, checks)
        self.assertIn({"bundle_id": BARE, "check": "context_binding", "pass": True, "message": "missing"}, checks)

    def test_build_is_deterministic_and_reuses_an_identical_version(self):
        other = self.root / "out2"
        version, _ = self.build(other)
        self.assertEqual(version, self.version)
        mine = {p.relative_to(self.base): p.read_bytes() for p in self.base.rglob("*") if p.is_file()}
        theirs = {p.relative_to(other / version): p.read_bytes() for p in (other / version).rglob("*") if p.is_file()}
        self.assertEqual(mine, theirs)
        self.assertEqual(self.build(other)[0], version)
        self.assertEqual(sorted(p.name for p in other.iterdir()), sorted(["current.json", version]))

    def test_refuses_to_rewrite_a_differing_version(self):
        other = self.root / "out3"
        version, _ = self.build(other)
        availability = other / version / "events" / OK / "availability.json.zst"
        data = bytearray(availability.read_bytes())
        data[len(data) // 2] ^= 1
        availability.write_bytes(bytes(data))
        with self.assertRaises(ResearchError):
            self.build(other)
        self.assertEqual(read_json(other / "current.json")["version"], version)


class CanonicalStreamTest(unittest.TestCase):
    def test_streamed_pieces_are_exactly_the_canonical_bytes(self):
        document = {"z": [{"b": 1, "a": [1, 2, {"y": None, "x": "é\n"}]}, [], {}], "a": {"k": [3.5, True]}, "m": "ü",
                    "e": [], "o": {}}
        for value in (document, [], {}, [1], "text", 7, None):
            self.assertEqual(b"".join(builder.document_pieces(value)), dumps(value))

    def test_reader_returns_exact_slices(self):
        reader = builder._Reader([b"abc", b"", b"defg", b"h"])
        self.assertEqual([reader.read(2), reader.read(3), reader.read(10), reader.read(1)], [b"ab", b"cde", b"fgh", b""])


class PackFailureTest(unittest.TestCase):
    def test_a_pack_that_cannot_build_is_recorded_not_dropped(self):
        with tempfile.TemporaryDirectory() as directory:
            key = Path(directory) / "aaaaaaaaaaaaaaaa"
            key.mkdir()
            corpus_result(key, OK)
            # A committed result cannot be edited without breaking its receipt, so the
            # pack step is made to fail directly.
            build_root = Path(directory) / "out"
            original = builder.series.profile_tables
            builder.series.profile_tables = lambda output: (_ for _ in ()).throw(ResearchError("no transitions"))
            try:
                version, failures = build_quiet([key], build_root)
            finally:
                builder.series.profile_tables = original
            self.assertEqual(failures, [(OK, "ResearchError: no transitions")])
            rows = read_json(build_root / version / "events.json")["events"]
            self.assertEqual((rows[0]["pack"], rows[0]["pack_error"]), ("build_failed", "ResearchError: no transitions"))
            self.assertFalse((build_root / version / "events").exists())
            manifest = json.loads((build_root / version / "manifest.json").read_bytes())
            self.assertEqual(manifest["events"], {})


class ProbeChunkTest(unittest.TestCase):
    """Probes leave the overlay for chunk files; joined back they are exactly the old detail.probes."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.key = self.root / "aaaaaaaaaaaaaaaa"
        self.key.mkdir()

    def output(self, bundle):
        return self.key / bundle / "run" / ATTEMPT / "cross" / "output"

    def built(self, bundle=PROBES, name="out"):
        version, failures = build_quiet([self.key], self.root / name)
        self.assertEqual(failures, [])
        return self.root / name / version

    def chunk_lines(self, base, bundle, path):
        return list(pack_reader(base, bundle).lines(path[:-4], max_line=1 << 24))

    def test_joined_chunks_equal_the_old_detail_probes(self):
        corpus_result(self.key, PROBES, before_commit=add_execution_evidence)
        base = self.built()
        overlay = pack_reader(base, PROBES).document("overlays/cross.json", LIMIT)
        events, _, _ = discover([self.key], CONFIG)
        old = overlays.episode_intervals(events[0].output("cross"), "cross", CONFIG["lenses"]["cross"], BOOKS)["items"]
        self.assertEqual(len(overlay["items"]), len(old))
        chunks = {}
        for item, want in zip(overlay["items"], old):
            probes = item["probes"]
            self.assertEqual(set(probes), {"state", "reason", "count", "chunk"})
            self.assertNotIn("items", item["detail"]["probes"])
            expected = want["detail"]["probes"]
            self.assertEqual((probes["state"], probes["reason"], probes["count"]),
                             (expected["state"], expected["reason"], len(expected["items"])))
            if probes["chunk"] is None:
                self.assertEqual(expected["items"], [])
                joined = []
            else:
                if probes["chunk"] not in chunks:
                    chunks[probes["chunk"]] = {r["id"]: r["probes"] for r in self.chunk_lines(base, PROBES, probes["chunk"])}
                joined = chunks[probes["chunk"]][item["id"]]
            self.assertEqual(joined, expected["items"])
            rejoined = copy.deepcopy(item)
            rejoined["detail"]["probes"]["items"] = joined
            del rejoined["probes"]
            self.assertEqual(dumps(rejoined), dumps(want))
        self.assertEqual(sum(1 for item in overlay["items"] if item["probes"]["count"] == 60), 3)
        self.assertEqual(overlay["probes"], {"state": "ok", "reason": None})

    def test_chunk_boundary_falls_at_64_items(self):
        corpus_result(self.key, PROBES, episodes=many_fill_episodes(70), before_commit=add_execution_evidence)
        base = self.built()
        pack = read_json(base / "events" / PROBES / "manifest.json")
        overlay = pack_reader(base, PROBES).document("overlays/cross.json", LIMIT)
        items = overlay["items"]
        self.assertEqual(len(items), 70)
        self.assertEqual(sorted(n for n in pack["files"] if n.startswith("probes/")),
                         ["probes/cross/0.ndjson.zst", "probes/cross/1.ndjson.zst"])
        self.assertEqual({i["probes"]["chunk"] for i in items[:64]}, {"probes/cross/0.ndjson.zst"})
        self.assertEqual({i["probes"]["chunk"] for i in items[64:]}, {"probes/cross/1.ndjson.zst"})
        first = self.chunk_lines(base, PROBES, "probes/cross/0.ndjson.zst")
        second = self.chunk_lines(base, PROBES, "probes/cross/1.ndjson.zst")
        self.assertEqual([r["id"] for r in first], [i["id"] for i in items[:64]])
        self.assertEqual([r["id"] for r in second], [i["id"] for i in items[64:]])
        self.assertTrue(all(len(r["probes"]) == 60 for r in first + second))
        self.assertEqual(pack["files"]["probes/cross/1.ndjson.zst"]["logical"]["records"], 6)

    def test_a_chunk_without_probes_is_not_written(self):
        # Only the first 64 items have a fill (and so probes); items after them are unfilled.
        fills = many_fill_episodes(64)
        unfilled = [{k: v for k, v in e.items() if k != "fill"} for e in many_fill_episodes(70)[64:]]
        corpus_result(self.key, PROBES, episodes=fills + unfilled, before_commit=add_execution_evidence)
        base = self.built()
        pack = read_json(base / "events" / PROBES / "manifest.json")
        self.assertEqual(sorted(n for n in pack["files"] if n.startswith("probes/")), ["probes/cross/0.ndjson.zst"])
        items = pack_reader(base, PROBES).document("overlays/cross.json", LIMIT)["items"]
        self.assertTrue(all(i["probes"] == {"state": "ok", "reason": None, "count": 0, "chunk": None}
                            for i in items[64:]))

    def test_legacy_inputs_have_no_chunks(self):
        corpus_result(self.key, PROBES)
        base = self.built()
        pack = read_json(base / "events" / PROBES / "manifest.json")
        self.assertFalse([n for n in pack["files"] if n.startswith("probes/")])
        item = pack_reader(base, PROBES).document("overlays/cross.json", LIMIT)["items"][0]
        self.assertEqual(item["probes"], {"state": "unavailable", "reason": "legacy input: probes not recorded",
                                          "count": 0, "chunk": None})


class RetentionTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.key = self.root / "aaaaaaaaaaaaaaaa"
        self.key.mkdir()
        for bundle in (PROBES, OTHER):
            corpus_result(self.key, bundle, before_commit=add_execution_evidence)

    def charge(self, base, bundle):
        reader = pack_reader(base, bundle)
        return sum(realism.ProbeBudget.cost(row) for path in sorted(reader.manifest["files"])
                   if path.startswith("probes/") for line in reader.lines(path[:-4]) for row in line["probes"])

    def test_probe_rows_over_the_old_cumulative_budget_across_events_succeed(self):
        version, failures = build_quiet([self.key], self.root / "measure")
        self.assertEqual(failures, [])
        base = self.root / "measure" / version
        charges = [self.charge(base, bundle) for bundle in (PROBES, OTHER)]
        self.assertEqual(charges[0], charges[1])
        # One event fits; both together exceed the cap, which the old build charged cumulatively.
        cap = charges[0] + charges[0] // 2
        with mock.patch.object(realism, "MAX_PROBE_STATE", cap):
            version, failures = build_quiet([self.key], self.root / "shared")
        self.assertEqual(failures, [])
        rows = read_json(self.root / "shared" / version / "events.json")["events"]
        self.assertEqual([r["pack"] for r in rows], ["ok", "ok"])

    def test_one_event_over_the_per_event_charge_is_a_visible_build_failure(self):
        with mock.patch.object(realism, "MAX_PROBE_STATE", 1):
            version, failures = build_quiet([self.key], self.root / "bound")
        self.assertEqual([bundle for bundle, _ in failures], [PROBES, OTHER])
        self.assertIn("retained probe state budget", failures[0][1])
        rows = read_json(self.root / "bound" / version / "events.json")["events"]
        self.assertEqual([r["pack"] for r in rows], ["build_failed", "build_failed"])
        self.assertEqual(list((self.root / "bound" / version / "events").glob("*")), [])
        self.assertEqual(read_json(self.root / "bound" / version / "manifest.json")["events"], {})

    def test_the_bound_is_6_gib(self):
        self.assertEqual(realism.MAX_PROBE_STATE, 6 * 1024 ** 3)

    def test_the_event_total_across_lenses_is_bounded_not_only_each_lens(self):
        version, _ = build_quiet([self.key], self.root / "measure")
        charge = self.charge(self.root / "measure" / version, PROBES)
        events, _, _ = discover([self.key], CONFIG)
        output = events[0].output("cross")
        lens = CONFIG["lenses"]["cross"]
        with mock.patch.object(realism, "MAX_PROBE_STATE", charge + charge // 2):
            budget = realism.ProbeBudget()
            overlays.episode_intervals(output, "cross", lens, BOOKS, event_budget=budget)   # one lens fits
            self.assertEqual(budget.used, charge)
            overlays.episode_intervals(output, "cross", lens, BOOKS)                         # each lens alone fits
            with self.assertRaisesRegex(ResearchError, "retained probe state budget"):
                overlays.episode_intervals(output, "cross", lens, BOOKS, event_budget=budget)


class ResultsRootTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.results = self.root / "results"
        self.key = self.results / "aaaaaaaaaaaaaaaa"
        self.key.mkdir(parents=True)
        corpus_result(self.key, OK)

    def test_a_key_dir_outside_the_results_root_is_rejected_before_any_output(self):
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir()
        with self.assertRaisesRegex(ResearchError, "outside the results root"):
            build_quiet([self.key], self.root / "out", results_root=elsewhere)
        self.assertFalse((self.root / "out").exists())

    def test_the_root_itself_and_parent_traversal_are_not_key_dirs_inside_it(self):
        with self.assertRaisesRegex(ResearchError, "outside the results root"):
            build_quiet([self.results], self.root / "out", results_root=self.results)
        with self.assertRaisesRegex(ResearchError, "outside the results root"):
            build_quiet([self.key / ".." / ".."], self.root / "out", results_root=self.results)

    def test_cli_requires_the_root_and_rejects_an_outside_key_dir(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            main(["build", str(self.key), "--out", str(self.root / "cli")])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("--results-root", stderr.getvalue())
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir()
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            main(["build", str(self.key), "--out", str(self.root / "cli"), "--results-root", str(elsewhere)])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("outside the results root", stderr.getvalue())
        self.assertFalse((self.root / "cli").exists())

    def test_cli_exits_zero_inside_the_root_and_nonzero_on_a_build_failure(self):
        alias = self.root / "alias"
        alias.symlink_to(self.root, target_is_directory=True)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(["build", str(alias / "results" / self.key.name), "--out", str(self.root / "cli"),
                                   "--results-root", str(alias / "results")]), 0)
        corpus_result(self.key, PROBES, before_commit=add_execution_evidence)
        with mock.patch.object(realism, "MAX_PROBE_STATE", 1), contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(["build", str(self.key), "--out", str(self.root / "cli2"),
                                   "--results-root", str(self.results)]), 1)


if __name__ == "__main__":
    unittest.main()
