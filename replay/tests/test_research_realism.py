"""Execution realism research arithmetic; synthetic committed evidence only."""

import tempfile
import unittest
from fractions import Fraction
from pathlib import Path
from unittest import mock

from replay.research import realism
from replay.research.config import load
from replay.research.jsonio import ResearchError
from replay.research.jsonio import file_identity, read_json
from replay.research.overlays import episode_intervals
from replay.tests.research_fixtures import (ATTEMPT, BOOKS, SCALE, add_execution_evidence, corpus_result, cross_output,
                                            probe, write_json)



class ExactArithmeticTest(unittest.TestCase):
    def test_steps_are_not_contracts_or_native_atoms(self):
        row = realism.probe_detail(probe(), Fraction("0.01"), 36, "USD")
        self.assertEqual(row["matched_sets"], "5")
        self.assertEqual(row["decision_edge_per_set"], "0.03")
        self.assertEqual(row["value_exact"], "0.01")
        self.assertEqual(row["leg_loss_gross_exact"], "0.005")

    def test_nonterminating_ratio_remains_exact(self):
        self.assertEqual(realism.exact_ratio(Fraction("3.05") / 1067), "61/21340")

    def test_threshold_never_uses_arrival_or_opening_value(self):
        row = realism.probe_detail(probe(decision_value=0, value=1000 * SCALE), Fraction("0.01"), 36, "USD")
        old = probe()
        del old["decision"]["value"]
        del old["decision"]["legs"]
        self.assertIsNone(realism.probe_detail(old, Fraction("0.01"), 36, "USD")["decision_edge_per_set"])

    def test_unresolved_probe_is_missing_not_zero(self):
        raw = probe()
        raw.update(decision=None, status="not_confirmed", matched_steps=None, value=None, leg_loss_gross=None)
        row = realism.probe_detail(raw, Fraction("0.01"), 36, "USD")
        self.assertIsNone(row["matched_sets"])
        self.assertIsNone(row["value_exact"])
        self.assertIsNone(row["decision_edge_per_set"])

    def test_unknown_probe_fields_are_rejected_not_dropped(self):
        raw = {**probe(), "unexpected": "evidence"}
        with self.assertRaisesRegex(ResearchError, "probe fields"):
            realism.probe_detail(raw, Fraction("0.01"), 36, "USD")

    def test_float_boolean_and_noncanonical_steps_are_rejected(self):
        for steps in (True, 1.5, "01", "-1", "1.0"):
            with self.subTest(steps=steps), self.assertRaises(ResearchError):
                realism.probe_detail(probe(steps=steps), Fraction("0.01"), 36, "USD")

    def test_signed_integer_limit_counts_magnitude_digits(self):
        amount = -(10 ** 80 - 1)
        row = realism.probe_detail(probe(value=amount), Fraction("0.01"), 36, "USD")
        self.assertEqual(Fraction(row["value_exact"]), Fraction(amount, SCALE))
        with self.assertRaisesRegex(ResearchError, "canonical integer"):
            realism.probe_detail(probe(value=-(10 ** 81 - 1)), Fraction("0.01"), 36, "USD")


CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "research.json"
CONFIG = load(CONFIG_PATH)
BUNDLE = "bundle_" + "9" * 24


CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "research.json"
CONFIG = load(CONFIG_PATH)
BUNDLE = "bundle_" + "9" * 24


class ProbeIngestTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.key = self.root / "aaaaaaaaaaaaaaaa"
        self.key.mkdir()
        self.result = corpus_result(self.key, BUNDLE, before_commit=add_execution_evidence)

    def tearDown(self):
        self.tmp.cleanup()

    def output(self):
        return self.result / "run" / ATTEMPT / "cross" / "output"

    def test_overlay_carries_exact_probe_rows_before_they_are_chunked(self):
        items = episode_intervals(self.output(), "cross", CONFIG["lenses"]["cross"], BOOKS)["items"]
        first = items[0]["detail"]["probes"]
        self.assertEqual((first["state"], len(first["items"])), ("ok", 60))
        self.assertEqual(first["items"][0]["decision"]["value"], str(6 * SCALE // 10))
        self.assertEqual(first["items"][0]["decision_edge_per_set"], "0.03")
        self.assertEqual(items[0]["detail"]["edge_per_set"], "0.03")
        self.assertEqual((items[0]["detail"]["flags"]["pairing_class"], items[0]["detail"]["flags_state"]),
                         ("series_moneyline", "ok"))

    def test_tampered_probe_is_rejected_before_rows(self):
        output = self.output()
        with (output / "probes.ndjson").open("ab") as handle:
            handle.write(b"{}\n")
        with self.assertRaisesRegex(ResearchError, "identity mismatch"):
            episode_intervals(output, "cross", CONFIG["lenses"]["cross"], BOOKS)

    def test_missing_or_duplicate_probe_grid_is_rejected(self):
        output = self.output()
        rows = (output / "probes.ndjson").read_bytes().splitlines(keepends=True)
        for modified, reason in ((rows[:-1], "incomplete"), (rows + rows[:1], "duplicate")):
            (output / "probes.ndjson").write_bytes(b"".join(modified))
            manifest = read_json(output / "manifest.json")
            manifest["files"]["probes.ndjson"] = {**file_identity(output / "probes.ndjson"), "records": len(modified)}
            write_json(output / "manifest.json", manifest)
            with self.assertRaisesRegex(ResearchError, reason):
                episode_intervals(output, "cross", CONFIG["lenses"]["cross"], BOOKS)

    def test_probe_memory_bounds_fail_visibly(self):
        output = self.output()
        for constant, value, message in (("MAX_PROBE_ROWS", 1, "row budget"), ("MAX_PROBE_BYTES", 1, "byte budget"),
                                         ("MAX_LINE", 1, "line bound")):
            with mock.patch.object(realism, constant, value):
                with self.assertRaisesRegex(ResearchError, message):
                    episode_intervals(output, "cross", CONFIG["lenses"]["cross"], BOOKS)

    def test_retained_probe_state_is_charged_per_lens(self):
        with mock.patch.object(realism, "MAX_PROBE_STATE", 1):
            with self.assertRaisesRegex(ResearchError, "retained probe state budget"):
                episode_intervals(self.output(), "cross", CONFIG["lenses"]["cross"], BOOKS)

    def test_legacy_inputs_are_explicitly_unavailable(self):
        output = self.root / "old"
        cross_output(output)
        items = episode_intervals(output, "cross", CONFIG["lenses"]["cross"], BOOKS)["items"]
        self.assertEqual(items[0]["detail"]["probes"]["state"], "unavailable")
        self.assertEqual(items[0]["detail"]["flags_state"], "unavailable")


if __name__ == "__main__":
    unittest.main()
