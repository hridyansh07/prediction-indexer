"""The hedged maker browser report: numbers equal their sources, and refusals.

Every game here is invented by ``replay.maker_report.synthetic``.
"""

from collections import Counter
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

from replay.economic_sdk import bounds
from replay.economic_sdk.storage import stored_lines
from replay.maker_report import __main__ as cli, export, observed, synthetic
from replay.maker_report.collect import Event, dec, ratio, read_run
from replay.preparation import encoded, sha
from replay.strategies.hedged_maker.evaluate import THRESHOLDS
from replay.strategies.hedged_maker.output import (BASE, BODIES, CELLS, DIRECTIONS, FAMILIES, MANIFEST, MS, PATHS,
                                                   QUANTITY, ROWS, SCENARIOS, MakerWriter, read_manifest, read_result)
from replay.streams.protocol import ProtocolError

PARTS = "spread adverse slippage unattributed residual_floor".split()
FEES = "maker_fees hedge_fees exit_fees".split()


def load(root, name):
    return json.loads((root / name).read_bytes())


def rows(root):
    """The stored rows of one run, straight from its file."""
    return [json.loads(x) for x in stored_lines(root, ROWS, read_manifest(root)["stream"], bounds.MAX_LINE)]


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

    def test_observations_equal_the_stored_rows(self):
        """Edges, moves, endings and refusals of whole slices, added up again from the files."""
        cent, thin = Decimal("0.0001"), set()
        for block, direction, path in product(("development", "held_out"), DIRECTIONS, "PN"):
            edge, after, endings, blocks = Counter(), {}, Counter(), {"quote": Counter(), "hedge": Counter()}
            maker = DIRECTIONS[direction][0]
            unit = Decimal(QUANTITY[maker]).scaleb(-18)
            for event, game in self.games.items():
                if game["block"] != block or not game["eligible"]:
                    continue
                root = self.raw / block / f"{int(event.rsplit(':', 1)[1]):03}" / direction / "on" / "100-100"
                fills = {}
                for row in rows(root):
                    body = row["body"]
                    if row["path"] != path or row["mode"] != "policy":
                        continue
                    if row["kind"] == "fill":
                        fills[row["n"]] = body
                        qty, p, best, h0 = (Decimal(body[k]) for k in ("qty", "price", "hedge_best", "h0"))
                        edge.update(contracts=qty * unit, quoted=qty * unit * (10000 - p - best) * cent,
                                    waiting=qty * unit * (best - h0) * cent,
                                    at_fill=qty * unit * (10000 - p - h0) * cent)
                    elif row["kind"] == "mark":
                        fill = fills[body["fill"]]
                        for side, reason, was, now in (("maker", "reason", fill["bid0"], body["bid"]),
                                                       ("hedge", "hedge_reason", fill["h0"], body["hedge_ask"])):
                            total = after.setdefault((side, str(int(body["horizon_ns"]) // 10**9)), Counter())
                            if now is None:
                                total["missing"] += 1
                                total["empty"] += body[reason] == "ok"
                                continue
                            better = Decimal(now) - Decimal(was)
                            total.update(fills=1, total=Decimal(fill["qty"]) * unit * cent * (
                                better if side == "maker" else -better))
                    elif row["kind"] == "quoting":
                        endings["filled"] += int(body["filled"])
                        endings["rested_ns"] += int(body["rested_ns"])
                        for how in ("cancelled", "rejected", "censored"):
                            endings.update({(how, reason): int(n) for reason, n in body[how].items()})
                        for side, counts in blocks.items():
                            counts.update({k: int(v) for k, v in body[side + "_blocks"].items()})
            shown = load(self.out, f"slices/{block}/{direction}.on.100-100.{path}.json")
            self.assertEqual(Decimal(shown["edge"]["contracts"]), edge["contracts"])
            for name in ("quoted", "waiting", "at_fill"):
                self.assertEqual(Decimal(shown["edge"][name]["total"]), edge[name])
            self.assertEqual(sum(Decimal(shown["edge"][k]["total"]) for k in ("quoted", "waiting")),
                             Decimal(shown["edge"]["at_fill"]["total"]))
            self.assertEqual(len(shown["moves"]), len(after))
            for row in shown["moves"]:
                source = after[row["side"], row["after_s"]]
                self.assertEqual((Decimal(row["total"]), row["fills"], row["missing"]),
                                 (source["total"], source["fills"], source["missing"]))
                self.assertEqual(row["missing_reasons"].get("empty", 0), source["empty"])
                thin.add(row["thin"])
            got = shown["quoting"]["event"]
            ended = Counter({(how, k): n for how, counts in got["endings"].items() if how != "filled"
                             for k, n in counts.items()}, filled=got["endings"]["filled"])
            self.assertEqual(ended + Counter(rested_ns=int(Decimal(got["rested_s"]) * 10**9)), +endings)
            self.assertEqual(got["orders"], shown["totals"]["event"]["orders"])
            self.assertEqual(ended.total(), got["orders"])
            self.assertAlmostEqual(float(got["per_hour"]),
                                   got["filled_orders"] * 3600 / float(got["rested_s"]), places=5)
            self.assertEqual((shown["quote_blocks"], shown["hedge_blocks"]), (blocks["quote"], blocks["hedge"]))
        self.assertEqual(thin, {True, False})

    def test_a_run_shows_the_observations_of_its_fills(self):
        event = next(e for e, g in self.games.items() if g["block"] == "development")
        run = load(self.out, f"games/{self.games[event]['key']}/make_pm.on.100-100.json")["paths"]["N"]
        source = [r for r in rows(self.raw / "development" / f"{int(event.rsplit(':', 1)[1]):03}/make_pm/on/100-100")
                  if r["path"] == "N" and r["mode"] == "policy"]
        fills = {r["n"]: r["body"] for r in source if r["kind"] == "fill"}
        shown = {str(f["row"]): f for o in run["orders"] for f in o["fills"]}
        self.assertEqual(shown.keys(), fills.keys())
        for n, body in fills.items():
            self.assertEqual((shown[n]["quoted_hedge"], shown[n]["rested_s"]),
                             (dec(int(body["hedge_best"]), 4), dec(int(body["rested_ns"]), 9)))
            self.assertEqual([m["after_s"] for m in shown[n]["marks"]], ["1", "5", "30"])

    def test_results_without_observations_are_refused_plainly(self):
        source = self.raw / "development" / "001" / "make_pm" / "on" / "100-100"
        manifest = read_manifest(source)
        event = Event(manifest["event_id"], synthetic.snapshot(synthetic.roster(31, 42)[manifest["event_id"]], 1))
        old, new = self.out.parent / "old", "rested_ns hedge_best hedge_last h0 bid0".split()
        old.mkdir()
        names = "protocol_sha256 event_id shape_id direction scenario".split()
        writer = MakerWriter(old, **{name: manifest[name] for name in names},
                             maker_ns=int(manifest["maker_ns"]), hedge_ns=int(manifest["hedge_ns"]))
        for row in rows(source):
            if row["kind"] in ("mark", "quoting"):
                continue
            if row["kind"] == "fill":
                for name in new:
                    del row["body"][name]
            with patch.dict(BODIES, fill=" ".join(x for x in BODIES["fill"].split() if x not in new)):
                writer.row(int(row["t_ns"]), int(row["scope"]), row["path"], row["mode"], row["kind"], row["body"])
        writer.finish()
        with self.assertRaisesRegex(ProtocolError, "replay this game with the current strategy"):
            read_run(old, event)
        with self.assertRaisesRegex(ProtocolError, "protocol"):  # Any other refusal keeps its own words.
            read_run(source, event, "0" * 64)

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

    def test_a_move_against_us_is_negative_on_both_venues(self):
        fill = dict(local_bid=4000, hedge_ask=5500, marks={
            1: (3900, 4100, "ok", 5600, 5700, "ok"), 5: (None, 4100, "ok", 5300, 5400, "ok"),
            30: (None, None, "stale", None, None, "book")})
        self.assertEqual(observed.moves(fill), {1: ((-100, "ok"), (-200, "ok")), 5: ((None, "empty"), (100, "ok")),
                                                30: ((None, "stale"), (None, "book"))})
        self.assertEqual(observed.moves(fill | dict(local_bid=None, hedge_ask=None))[1],
                         ((None, "origin"), (None, "origin")))

    def test_a_fill_without_a_hedge_price_is_counted_apart(self):
        fill = dict(order=1, qty=10**7, price=4000, quoted_hedge=5400, hedge_ask=5500, local_bid=4000, marks={})
        part = observed.Observed()
        for change in ({}, dict(hedge_ask=None)):
            part._fill("a", fill | change)
        body = part.body("N")
        self.assertEqual((body["edge"]["fills"], body["edge"]["missing"], body["edge"]["contracts"]), (1, 1, "10"))
        self.assertEqual([body["edge"][k] for k in ("quoted", "waiting", "at_fill")], [
            dict(total="0.6", average="0.06"), dict(total="-0.1", average="-0.01"), dict(total="0.5", average="0.05")])
        self.assertIsNone(body["moves"][0]["average"])
        self.assertIsNone(body["quoting"]["event"]["per_hour"])

    def test_averages_round_half_up(self):
        self.assertEqual([observed.average(x, 3) for x in (100, -100)], ["0.003333", "-0.003333"])
        self.assertIsNone(observed.average(0, 0))

    def test_a_game_folder_is_a_hash_of_its_id(self):
        self.assertEqual(export.slug("a:B"), hashlib.sha256(b"a:B").hexdigest()[:16])


if __name__ == "__main__":
    unittest.main()
