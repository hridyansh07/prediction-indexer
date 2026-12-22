"""The hedged maker browser report: numbers equal their sources, and refusals.

Every game here is invented by ``replay.maker_report.synthetic``.
"""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from decimal import Decimal
import hashlib
import io
from itertools import product
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from replay.maker_report import __main__ as cli, export, synthetic
from replay.maker_report.collect import Event, dec, ratio, read_run
from replay.preparation import encoded, sha
from replay.strategies.hedged_maker.evaluate import THRESHOLDS
from replay.strategies.hedged_maker.output import (BASE, CELLS, DIRECTIONS, FAMILIES, MANIFEST, MS, PATHS, SCENARIOS,
                                                   read_result)
from replay.streams.protocol import ProtocolError

PARTS = "spread adverse slippage unattributed residual_floor".split()
FEES = "maker_fees hedge_fees exit_fees".split()


def load(root, name):
    return json.loads((root / name).read_bytes())


def tree(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


class ReportTest(unittest.TestCase):
    """One full-size report, with all the raw output it came from."""

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        cls.out, cls.raw, cls.evaluations = root / "report", root / "raw", {}

        def recorded(results, games, block, **kwargs):
            cls.evaluations[block] = synthetic_evaluate(results, games, block, **kwargs)
            return cls.evaluations[block]

        synthetic_evaluate = synthetic.evaluate
        with patch.object(synthetic, "evaluate", recorded):
            synthetic.write(cls.out, results=cls.raw)
        cls.index = load(cls.out, "index.json")
        cls.games = {g["id"]: g for g in cls.index["games"]}
        cls.source = {}
        for path in cls.raw.rglob(MANIFEST):
            result = read_result(path.parent)
            event, direction, scenario, cell = result.key
            cls.source[event, direction, scenario, cell] = result

    def test_every_run_equals_its_verified_summary(self):
        self.assertEqual(len(self.source), 73 * 20)
        for (event, direction, scenario, cell), result in self.source.items():
            run = load(self.out, f"games/{self.games[event]['key']}/{direction}.{scenario}."
                                 f"{cell[0] // MS}-{cell[1] // MS}.json")
            self.assertEqual(run["manifest_sha256"], result.manifest_sha256)
            for path in PATHS:
                shown = run["paths"][path]
                for family in FAMILIES:
                    source = result.summaries[path, "policy", family]
                    got = shown["summary"] if family == "event" else shown["families"][family]
                    for name in (*PARTS, *FEES, "conditional", "filled", "paired", "on_time", "exited", "held",
                                 "pending", "imputed", "missed", "flagged"):
                        self.assertEqual(got[name], dec(source[name]), (event, name))
                    self.assertEqual(got["net"], None if source["net"] is None else dec(source["net"]))
                    self.assertEqual(got["orders"], source["orders"])
                    parts = sum(Decimal(got[n]) for n in PARTS) - sum(Decimal(got[n]) for n in FEES)
                    self.assertEqual(parts, Decimal(got["conditional"]))
                self.orders_add_up(shown)

    def orders_add_up(self, shown):
        """The order stories hold exactly the money and sizes of the summary."""
        for name in ("spread", "adverse", "slippage", "unattributed", *FEES):
            self.assertEqual(sum(Decimal(o["money"][name]) for o in shown["orders"]), Decimal(shown["summary"][name]))
        for name in ("filled", "paired", "on_time", "exited", "held", "pending"):
            self.assertEqual(sum(Decimal(o[name]) for o in shown["orders"]), Decimal(shown["summary"][name]))
        self.assertEqual(len(shown["orders"]), shown["summary"]["filled_orders"])

    def test_totals_are_the_sum_of_eligible_games(self):
        for block in self.index["blocks"]:
            events = [e for e, g in self.games.items() if g["block"] == block["block"] and g["eligible"]]
            for row in block["overview"]:
                row = dict(zip(self.index["overview_columns"], row, strict=True))
                key = row["direction"], row["scenario"], tuple(int(x) * MS for x in row["cell"].split("-"))
                source = [self.source[(e, *key)].summaries[row["path"], "policy", "event"] for e in events]
                nets = [s["net"] for s in source]
                self.assertEqual(row["net"], None if None in nets else dec(sum(nets)))
                self.assertEqual(row["conditional"], dec(sum(s["conditional"] for s in source)))
                self.assertEqual(row["filled"], dec(sum(s["filled"] for s in source)))
                part = load(self.out, f"slices/{block['block']}/{row['direction']}.{row['scenario']}.{row['cell']}."
                                      f"{row['path']}.json")
                self.assertEqual(part["totals"]["event"]["conditional"], row["conditional"])
                self.assertEqual(part["games_counted"], len(events))

    def test_the_decision_is_the_evaluators(self):
        verdicts = {}
        for block, report in self.evaluations.items():
            shown = load(self.out, f"decision/{block}.json")
            self.assertEqual(shown["results_sha256"], report["results_sha256"])
            for direction, source in report["directions"].items():
                got = shown["directions"][direction]
                verdicts[block, direction] = got["verdict"], got["stopped_by"]
                self.assertEqual(got["verdict"], source["verdict"])
                self.assertEqual([(g["rule"], g["passed"]) for g in got["gates"]],
                                 [(r["rule"], r["passed"]) for r in source["rules"]])
                self.assertEqual({g["effect"] for g in got["gates"] if g["decided"]},
                                 {"no_go": {"breach"} if got["stopped_by"] == "breach" else
                                  {"timing", "performance"}, "insufficient": {"evidence"}, "go": set()}[got["verdict"]])
                for row, cell in zip(got["performance"], source["cells"], strict=True):
                    self.assertEqual(row["gated"], cell["gated"])
                    self.assertEqual(row["total"], None if cell["total"] is None else dec(int(cell["total"])))
                    if cell["interval90"]:
                        self.assertEqual([row["low"]["exact"], row["high"]["exact"]], cell["interval90"])
        self.assertEqual(verdicts, {("development", "make_pm"): ("go", None),
                                    ("development", "make_k"): ("no_go", "timing"),
                                    ("held_out", "make_pm"): ("insufficient", "evidence"),
                                    ("held_out", "make_k"): ("no_go", "breach")})

    def test_the_awkward_cases_are_present(self):
        statuses, notices, idle = set(), set(), 0
        for game in self.games.values():
            for direction in DIRECTIONS:
                shown = load(self.out, f"games/{game['key']}/{direction}.on.100-100.json")["paths"]["N"]
                statuses |= {o["status"] for o in shown["orders"]}
                notices |= {(n["kind"], n["reason"]) for n in shown["notices"]}
                idle += not shown["orders"] and game["eligible"]
        self.assertLessEqual({"hedged", "hedged_late", "exited", "held", "unknown"}, statuses)
        self.assertLessEqual({("stop", "deadline"), ("breach", "loss")}, notices)
        self.assertGreater(idle, 0)
        self.assertEqual(sum(not g["eligible"] for g in self.games.values()), 2)
        self.assertEqual({p for g in self.games.values() for p in g["problems"]}, {"ineligible", "unknown_make_pm"})

    def test_the_first_load_stays_small(self):
        self.assertLess((self.out / "index.json").stat().st_size, 64 * 1024)
        self.assertLess(max(p.stat().st_size for p in (self.out / "slices").rglob("*.json")), 256 * 1024)

    def test_verify_catches_a_changed_file(self):
        self.assertEqual(export.verify(self.out), len(tree(self.out)) - 1)
        target = self.out / "index.json"
        before = target.read_bytes()
        self.addCleanup(target.write_bytes, before)
        target.write_bytes(before.replace(b"Synthetic data", b"Replay results"))
        with self.assertRaisesRegex(ProtocolError, "report file identity: index.json"):
            export.verify(self.out)

    def finish(self, evaluations, block="development"):
        """A one-game report over the kept output, closed with ``evaluations``."""
        event = next(e for e, g in self.games.items() if g["block"] == block)
        games = synthetic.roster(31, 42)
        report = export.Report(self.out.parent / f"small-{self.id()}-{block}", games, dict(
            kind="synthetic", label="Synthetic data", note=""))
        number = int(event.rsplit(":", 1)[1])
        root = self.raw / block / f"{number:03}"
        shape = Event(event, synthetic.snapshot(games[event], number))
        report.add(shape, {(d, s, c): read_run(root / d / s / f"{c[0] // MS}-{c[1] // MS}", shape)
                           for d, s, c in product(DIRECTIONS, SCENARIOS, CELLS)})
        return report.finish(evaluations)

    def test_an_evaluation_must_cover_exactly_these_results(self):
        with self.assertRaisesRegex(ProtocolError, "exactly these results"):
            self.finish([self.evaluations["development"]])

    def test_no_evaluation_means_no_verdict(self):
        index = load(self.finish([]), "index.json")
        block = index["blocks"][0]
        self.assertEqual((block["games_shown"], block["evaluated"], block["verdicts"]), (1, False, None))
        self.assertFalse((self.out.parent / f"small-{self.id()}-development" / "decision").exists())

    def test_held_out_games_need_their_evaluation(self):
        with self.assertRaisesRegex(ProtocolError, "held-out games need their evaluation"):
            self.finish([], "held_out")

    def test_build_reads_the_evaluators_inputs(self):
        """The command line path, up to the pinned roster and prepared snapshots."""
        event = next(e for e, g in self.games.items() if g["block"] == "development")
        number, games = int(event.rsplit(":", 1)[1]), synthetic.roster(31, 42)
        snap, root = synthetic.snapshot(games[event], number), self.out.parent
        protocol = encoded(dict(thresholds_sha256=THRESHOLDS.sha256, split_sha256=THRESHOLDS.split_sha256,
                                note="synthetic protocol, not a frozen one", snapshots={event: "0" * 64}))
        manifest = self.source[event, "make_pm", "on", BASE].manifest
        (root / "protocol.json").write_bytes(protocol)
        (root / "places.json").write_bytes(encoded({event: "/nowhere"}))
        (root / "split.json").write_bytes(encoded(dict(
            development=[dict(event=event, parts=["Away", "Home"])], held_out=[])))
        arguments = ["build", "--split", str(root / "split.json"), "--results",
                     str(self.raw / "development" / f"{number:03}"), "--protocol", str(root / "protocol.json"),
                     "--snapshots", str(root / "places.json"), "--out", str(root / "built")]
        with patch.object(cli, "load_split", return_value=games), \
                patch.object(cli, "load_snapshot", return_value=snap) as opened:
            with self.assertRaises(ProtocolError):  # these results bind another protocol
                cli.main(arguments)
            opened.assert_not_called()
            with patch.object(cli, "check_protocol", return_value=json.loads(protocol)) as checked, \
                    redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                cli.main(arguments)
            checked.assert_called_once_with(protocol, manifest["protocol_sha256"], None, "development")
            opened.assert_called_once_with("/nowhere", expected_sha256=sha("0" * 64))
        self.assertEqual(load(root / "built", "index.json")["games"][0]["label"], "Away v Home")
        with patch.object(cli, "load_split", return_value=games), self.assertRaises(ProtocolError):
            cli.main([a.replace("development", "held_out").replace("built", "never") for a in arguments])


class RulesTest(unittest.TestCase):
    def test_the_same_input_gives_the_same_bytes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            first, second = (synthetic.write(root / name, 2, 0, evaluated=False) for name in "ab")
            self.assertEqual(tree(first), tree(second))
            with self.assertRaisesRegex(ProtocolError, "existing report directory"):
                synthetic.write(first, 2, 0, evaluated=False)

    def test_an_unknown_gate_stops_the_export(self):
        rule = dict(rule="active_games", effect="evidence", passed=True, observed="12", threshold="10",
                    cell="100/100", path="P")
        self.assertEqual(export._gate(rule)["limit"], "10")
        for change in (dict(rule="new_rule"), dict(effect="other"), dict(extra=1)):
            with self.assertRaises(ProtocolError):
                export._gate(deepcopy(rule) | change)

    def test_decimals_are_exact(self):
        self.assertEqual([dec(v, 2) for v in (0, 5, -5, 150, -1200, None)], ["0", "0.05", "-0.05", "1.5", "-12", None])
        self.assertEqual(ratio(1, 3), "0.333333")
        self.assertIsNone(ratio(0, 0))

    def test_a_game_folder_is_a_hash_of_its_id(self):
        self.assertEqual(export.slug("a:B"), hashlib.sha256(b"a:B").hexdigest()[:16])


if __name__ == "__main__":
    unittest.main()
