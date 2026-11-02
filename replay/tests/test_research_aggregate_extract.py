"""Aggregate fact extraction, selection, fragments and the aggregate command (RESEARCH_AGGREGATES_V1 §9.1)."""

import contextlib
import hashlib
import io
import json
import random
import shutil
import sys
import tempfile
import types
import unittest
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

from replay.economic_sdk.availability_reader import book_id
from replay.research import overlays, realism
from replay.research.__main__ import main
from replay.research.aggregate import config as aggregate_config
from replay.research.aggregate import extract, facts, pipeline, select
from replay.research.config import load
from replay.research.files import Files
from replay.research.inputs import discover
from replay.research.jsonio import ResearchError, read_json
from replay.tests.research_fixtures import (ATTEMPT, KALSHI, PM_A, PM_B, S, SCALE, T0, add_execution_evidence,
                                            corpus_result, ndjson, write_json)

ROOT = Path(__file__).resolve().parents[2]
CONFIG = load(ROOT / "configs" / "research.json")
AGG = aggregate_config.load(ROOT / "configs" / "research_aggregates.json", CONFIG)
OK, BARE, NOPROF, FLENS, LOOSE, BROKEN, CONFLICT = ("bundle_" + c * 24 for c in "abcdef7")
CLAIM_K, CLAIM_B = "c" * 64, "e" * 64
REF_K, REF_A, REF_B = f"{KALSHI}#claim=0", "polymarket:9#claim=0", "polymarket:9#claim=1"
SET = f"{KALSHI},polymarket:9"


# ---------------------------------------------------------------- fixture helpers

def reinventory(output, *names):
    manifest = json.loads((output / "manifest.json").read_bytes())
    for name in names:
        data = (output / name).read_bytes()
        manifest["files"][name] = {"sha256": hashlib.sha256(data).hexdigest(), "byte_length": len(data),
                                   "records": data.count(b"\n")}
    write_json(output / "manifest.json", manifest)


def lens_output(staging, group="cross"):
    return staging / "run" / ATTEMPT / group / "output"


def episode_rows(output):
    return [json.loads(line) for line in (output / "episodes.ndjson").read_bytes().splitlines()]


def prepare(staging, *, probe_edit=None, policy_edit=None):
    """Execution evidence plus masks, maxima, profile books and availability on the default cross result."""
    add_execution_evidence(staging)
    output = lens_output(staging)
    entities = json.loads((output / "entities.json").read_bytes())
    masks = [[{"claim_id": CLAIM_K, "negated": True}, {"claim_id": CLAIM_K, "negated": False}],
             [{"claim_id": CLAIM_K, "negated": True}, {"claim_id": CLAIM_B, "negated": False}]]
    for entity, mask in zip(entities["scopes"][0], masks):
        entity["descriptor"]["mask_legs"] = mask
    write_json(output / "entities.json", entities)
    episodes = episode_rows(output)
    for row in episodes:
        row["maxima"] = {"gap_gross": str(3 * 10 ** 34), "gap_net": str(-10 ** 34)}
    ndjson(output / "episodes.ndjson", episodes)
    reinventory(output, "entities.json", "episodes.ndjson")
    if probe_edit is not None:
        rows = [json.loads(line) for line in (output / "probes.ndjson").read_bytes().splitlines()]
        ndjson(output / "probes.ndjson", probe_edit(rows, [e["episode_id"] for e in episodes if "fill" in e]))
        reinventory(output, "probes.ndjson")
    if policy_edit is not None:
        manifest = json.loads((output / "manifest.json").read_bytes())
        policy_edit(manifest["policy"]["fills"]["probes"])
        write_json(output / "manifest.json", manifest)
    profile = lens_output(staging, "profile")
    summary = json.loads((profile / "summary.json").read_bytes())
    row = {"instrument": KALSHI, "orientation": "outcome", "scope": 0, "usable_ns": str(700 * S),
           "two_sided_ns": str(600 * S), "unusable_ns": str(200 * S), "not_initialized_ns": "0"}
    summary["books"] = [row, {**row, "scope": 1, "usable_ns": str(100 * S), "two_sided_ns": str(100 * S)},
                        {**row, "instrument": PM_A, "two_sided_ns": str(300 * S), "usable_ns": str(200 * S)},
                        {**row, "instrument": PM_B, "two_sided_ns": str(500 * S), "usable_ns": str(150 * S)}]
    write_json(profile / "summary.json", summary)
    usable = lambda instrument, start, end: {"kind": "book", "entity": book_id(
        {"instrument": instrument, "orientation": "outcome"}), "scope": 0, "start_ns": str(T0 + start * S),
        "end_ns": str(T0 + end * S), "state": "usable", "reason": None}
    ndjson(profile / "availability.ndjson", [usable(KALSHI, 0, 700), usable(PM_A, 100, 300), usable(PM_B, 250, 400)])
    reinventory(profile, "availability.ndjson")


def relationships(*, conflict=False):
    items = [{"coverage": "EXHAUSTIVE", "left": REF_K, "left_venue": "kalshi", "relationship": "IDENTITY",
              "right": REF_A, "right_venue": "polymarket", "scope": "series"},
             {"coverage": "EXHAUSTIVE", "left": REF_K, "left_venue": "kalshi", "relationship": "MUTUAL_EXCLUSION",
              "right": REF_B, "right_venue": "polymarket", "scope": "series"}]
    if conflict:
        items.append({**items[1], "relationship": "IMPLICATION"})
    return items


def with_relationships(conflict=False):
    def edit(document):
        items = relationships(conflict=conflict)
        document["evidence"][0]["detail"]["context"]["relationships"] = items
        document["evidence"][0]["detail"]["sport"] = "esports"
        document["evidence"][0]["detail"]["topology"] = "best_of_series"
        # every evidence record repeats them; one repeats the first with its sides swapped
        swapped = {**items[0], "left": REF_A, "right": REF_K}
        document["evidence"].append({"provider": "universe", "detail": {"context": {"relationships": items + [swapped]}}})
    return edit


def break_episodes(staging):
    output = lens_output(staging)
    with (output / "episodes.ndjson").open("ab") as handle:
        handle.write(b"\n")


def build_corpus(key):
    corpus_result(key, OK, before_commit=prepare, context_edit=with_relationships())
    corpus_result(key, CONFLICT, before_commit=prepare, context_edit=with_relationships(conflict=True))
    corpus_result(key, BARE, context=False, before_commit=add_execution_evidence)
    corpus_result(key, NOPROF, excluded=("profile",), groups=("cross",))
    corpus_result(key, FLENS, failed_group="cross")
    corpus_result(key, LOOSE, commit=False)
    corpus_result(key, BROKEN, before_commit=break_episodes)


def by(rows, *fields):
    return {tuple(r[f] for f in fields) if len(fields) > 1 else r[fields[0]]: r for r in rows}


def extracted(key, **kwargs):
    events, _, _ = discover([key], CONFIG, prefer_later=True)
    return {event.bundle_id: extract.extract_event(event, CONFIG, AGG) for event in events}


# ---------------------------------------------------------------- extraction

class ExtractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name).resolve()
        cls.key = cls.root / "results" / "aaaaaaaaaaaaaaaa"
        cls.key.mkdir(parents=True)
        build_corpus(cls.key)
        cls.rows = extracted(cls.key)

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def table(self, bundle, name):
        return self.rows[bundle][name]

    def test_every_event_and_configured_lens_has_a_visible_row(self):
        states = {b: t["events"][0]["state"] for b, t in self.rows.items()}
        self.assertEqual(states, {OK: "ok", CONFLICT: "ok", BARE: "ok", NOPROF: "no_profile", FLENS: "ok",
                                  LOOSE: "uncommitted", BROKEN: "extract_failed"})
        for bundle, tables in self.rows.items():
            self.assertEqual([r["lens"] for r in tables["event_lenses"]], AGG["lenses"], bundle)
            self.assertEqual(set(tables), set(facts.TABLES))
            for name, rows in tables.items():   # the schema accepts exactly these rows
                facts.table(rows, name)
        self.assertTrue(self.table(BROKEN, "events")[0]["message"].startswith("ResearchError:"))
        self.assertEqual(self.table(BROKEN, "episodes"), [])
        self.assertTrue(all(r["state"] == "failed" and "extraction failed" in r["reason"]
                            for r in self.table(BROKEN, "event_lenses") if r["lens"] == "cross"))

    def test_lens_states_and_reasons(self):
        ok = by(self.table(OK, "event_lenses"), "lens")
        self.assertEqual((ok["cross"]["state"], ok["cross"]["gross_episodes"], ok["cross"]["net_episodes"],
                          ok["cross"]["probes_state"]), ("ok", 1, 3, "ok"))
        self.assertEqual((ok["multi"]["state"], ok["multi"]["gross_episodes"]), ("not_run", None))
        failed = by(self.table(FLENS, "event_lenses"), "lens")["cross"]
        self.assertEqual(failed["state"], "failed")
        self.assertIn("detached state budget", failed["reason"])
        noprof = by(self.table(NOPROF, "event_lenses"), "lens")["cross"]
        self.assertEqual((noprof["state"], noprof["net_episodes"]), ("ok", None))
        self.assertIn("no profile", noprof["reason"])
        self.assertEqual(self.table(LOOSE, "events")[0]["message"], "no corpus_receipt.json")
        self.assertTrue(all(r["state"] == "failed" for r in self.table(LOOSE, "event_lenses")))
        self.assertEqual(self.table(NOPROF, "episodes"), [])

    def test_event_row_and_period(self):
        row = self.table(OK, "events")[0]
        start = datetime.fromtimestamp((T0 + 3600 * S) // S, tz=timezone.utc)
        week = start.isocalendar()
        self.assertEqual((row["event_id"], row["game"], row["title"], row["sport"], row["topology"]),
                         ("event:d1:" + "f" * 64, "league_of_legends", "Cloud9 vs LYON", "esports", "best_of_series"))
        self.assertEqual((row["scheduled_start_ns"], row["capture_start_ns"], row["capture_end_ns"]),
                         (T0 + 3600 * S, T0, T0 + 1800 * S))
        self.assertEqual((row["period_basis"], row["event_date"], row["event_week"]),
                         ("scheduled_start", start.date().isoformat(), f"{week.year}-W{week.week:02d}"))
        self.assertEqual((row["venues"], row["book_count"], row["context_state"]),
                         (["kalshi", "polymarket"], 3, "ok"))
        self.assertEqual((row["corpus_key"], row["key_prefix"]), (None, None))   # supplied at assembly

    def test_missing_context_keeps_episodes_and_books_visible(self):
        events = self.table(BARE, "events")[0]
        self.assertEqual((events["context_state"], events["game"], events["event_id"], events["participants"],
                          events["sport"]), ("missing", None, None, None, None))
        self.assertEqual(self.table(BARE, "relations"), [])
        episodes = self.table(BARE, "episodes")
        self.assertEqual(len(episodes), 4)
        self.assertTrue(all(r["market_types"] is None and r["relation"] is None for r in episodes))
        self.assertTrue(all(r["market_type"] is None for r in self.table(BARE, "episode_legs")))
        books = self.table(BARE, "books")   # the profile summary has no books[]: every book is visible, missing
        self.assertEqual([(r["book"], r["scope"], r["profile_state"], r["usable_ns"]) for r in books],
                         [(0, None, "missing", None), (1, None, "missing", None), (2, None, "missing", None)])

    def test_books_with_and_without_a_profile_row(self):
        books = [(r["book"], r["scope"], r["profile_state"], r["two_sided_ns"]) for r in self.table(OK, "books")]
        self.assertEqual(books, [(0, 0, "ok", 600 * S), (0, 1, "ok", 100 * S), (1, 0, "ok", 300 * S),
                                 (2, 0, "ok", 500 * S)])
        self.assertEqual(self.table(OK, "books")[0]["market_type"], "series_moneyline")
        self.assertEqual(self.table(OK, "books")[0]["claim_id"], CLAIM_K)

    def test_market_exposure_and_usable_time(self):
        markets = by(self.table(OK, "markets"), "market_id")
        # the PM market's two tokens quote at once: the larger scope-0 value counts, not their sum
        self.assertEqual(markets["polymarket:9"]["two_sided_ns"], 500 * S)
        self.assertEqual(markets[KALSHI]["two_sided_ns"], 700 * S)
        self.assertEqual(markets["polymarket:9"]["usable_ns"], 300 * S)    # [100,300) U [250,400)
        self.assertEqual((markets[KALSHI]["usable_ns"], markets[KALSHI]["availability_state"]), (700 * S, "ok"))
        bare = by(self.table(BARE, "markets"), "market_id")
        self.assertIsNone(bare["polymarket:9"]["two_sided_ns"])

    def test_joint_usable_time_is_the_intersection_of_market_unions(self):
        (row,) = self.table(OK, "market_sets")
        self.assertEqual((row["market_set"], row["market_count"], row["market_types"], row["venue_pair"],
                          row["joint_usable_ns"], row["joint_state"]), (SET, 2, "series_moneyline",
                                                                       "kalshi+polymarket", 300 * S, "ok"))
        self.assertEqual(row["relations"], ["IDENTITY", "MUTUAL_EXCLUSION"])
        union = extract.union([(0, 10), (5, 12), (20, 30), (30, 31)])
        self.assertEqual(union, [(0, 12), (20, 31)])
        self.assertEqual(extract.intersect(union, [(8, 25), (30, 40)]), [(8, 12), (20, 25), (30, 31)])
        rows = extract._market_set_rows("b", [{"market_set": "m1,m2", "venues": ["kalshi"], "relation": None}],
                                        {"known": True, "types": {}}, {"m1": [(0, 5)], "m2": None}, "ok")
        self.assertEqual((rows[0]["joint_usable_ns"], rows[0]["joint_state"], rows[0]["market_types"]),
                         (None, "missing", "unknown"))

    def test_relations_are_deduplicated_across_evidence_and_sides(self):
        rows = self.table(OK, "relations")
        self.assertEqual([(r["left"], r["right"], r["relationship"], r["state"], r["same_venue"]) for r in rows],
                         [(REF_K, REF_A, "IDENTITY", "ok", False), (REF_K, REF_B, "MUTUAL_EXCLUSION", "ok", False)])
        self.assertEqual((rows[0]["left_market_id"], rows[0]["right_market_id"], rows[0]["coverage"],
                          rows[0]["scope"]), (KALSHI, "polymarket:9", "EXHAUSTIVE", "series"))

    def test_a_claim_pair_with_two_relationships_is_a_conflict(self):
        rows = self.table(CONFLICT, "relations")
        pair = [r for r in rows if r["right"] == REF_B]
        self.assertEqual(sorted((r["relationship"], r["state"]) for r in pair),
                         [("IMPLICATION", "conflict"), ("MUTUAL_EXCLUSION", "conflict")])
        self.assertEqual([r["state"] for r in rows if r["right"] == REF_A], ["ok"])
        relations = {(r["route_id"]): r["relation"] for r in self.table(CONFLICT, "episodes") if r["kind"] == "net"}
        self.assertEqual(relations, {"route-0": "IDENTITY", "route-1": None})

    def test_implication_flips_with_a_swapped_pair(self):
        context = {"evidence": [{"detail": {"context": {"relationships": [
            {"left": "z#claim=0", "right": "a#claim=0", "relationship": "IMPLICATION", "coverage": "x",
             "scope": "series"}]}}}]}
        rows, lookup = extract.relation_rows("b", context)
        self.assertEqual([(r["left"], r["right"], r["relationship"]) for r in rows],
                         [("a#claim=0", "z#claim=0", "REVERSE_IMPLICATION")])
        self.assertEqual(lookup, {("a#claim=0", "z#claim=0"): "REVERSE_IMPLICATION"})

    def test_episode_rows_and_legs(self):
        episodes = self.table(OK, "episodes")
        net = sorted((r for r in episodes if r["kind"] == "net"), key=lambda r: (r["start_ns"], r["route_id"]))
        first = net[0]
        self.assertEqual((first["lens"], first["route_id"], first["scope"], first["duration_ns"], first["censored"],
                          first["end_reason"], first["basket_kind"]),
                         ("cross", "route-0", 0, 250_000_000, False, "KILL_PRICE", "CROSS_VENUE_COMPLETE_SET"))
        self.assertEqual((first["legs_key"], first["market_set"], first["market_count"], first["venue_pair"],
                          first["market_types"]), (f"{KALSHI}|complement,{PM_A}|outcome", SET, 2,
                                                   "kalshi+polymarket", "series_moneyline"))
        self.assertEqual((first["relation"], first["negated_legs"]), ("IDENTITY", 1))
        self.assertEqual(net[1]["relation"], "MUTUAL_EXCLUSION")
        self.assertEqual((first["pairing_class"], first["settlement_review"], first["stale_legs"],
                          first["flags_state"]), ("series_moneyline", False, 1, "ok"))
        self.assertEqual((first["gap_gross_max_exact"], first["gap_net_max_exact"]), ("0.03", "-0.01"))
        self.assertEqual((first["quantity_exact"], first["net_exact"], first["net"], first["net_unit"],
                          first["edge_per_set_exact"], first["t10_value_exact"]),
                         ("20", "0.6", 0.6, "USD", "0.03", "0.3"))
        self.assertEqual(first["seconds_from_scheduled_start_exact"], "-3560")
        gross = next(r for r in episodes if r["kind"] == "gross")
        self.assertEqual((gross["net_exact"], gross["quantity_exact"], gross["ref_status"], gross["flags_state"],
                          gross["gap_gross_max_exact"]), (None, None, None, "unavailable", "0.03"))
        legs = [r for r in self.table(OK, "episode_legs") if r["episode_id"] == first["episode_id"]]
        self.assertEqual([(r["leg"], r["instrument"], r["market_id"], r["venue"], r["orientation"], r["book"],
                           r["claim_id"], r["negated"], r["market_type"]) for r in legs],
                         [(0, KALSHI, KALSHI, "kalshi", "complement", 0, CLAIM_K, True, "series_moneyline"),
                          (1, PM_A, "polymarket:9", "polymarket", "outcome", 1, CLAIM_K, False,
                           "series_moneyline")])

    def test_reference_probe_join_and_selection_on_the_fixture(self):
        net = {r["start_ns"]: r for r in self.table(OK, "episodes") if r["kind"] == "net"}
        first = net[T0 + 40 * S]
        self.assertEqual((first["ref_status"], first["ref_matched_sets_exact"], first["ref_decision_sets_exact"],
                          first["ref_fill_ratio_exact"], first["ref_net_after_loss_exact"],
                          first["ref_executed_exact"]), ("partial", "5", "20", "0.25", "0.005", "0.005"))
        self.assertEqual(len([r for r in self.table(OK, "probes")]), 3 * 60)
        probe = self.table(OK, "probes")[0]
        self.assertEqual(set(probe), set(facts.SCHEMAS["probes"].names))
        # every probe executes alike: execution, depth and net tie, so the longer of the two episodes that
        # share a leg and overlap wins, and the third episode (later, disjoint) is untouched
        second = net[T0 + 40 * S + 100_000_000]
        self.assertEqual((first["selected"], first["displaced_by"], first["selection_rank"]),
                         (False, second["episode_id"], 2))
        self.assertEqual((second["selected"], second["selection_rank"]), (True, 1))
        self.assertEqual(net[T0 + 100 * S]["selected"], True)
        gross = next(r for r in self.table(OK, "episodes") if r["kind"] == "gross")
        self.assertEqual((gross["selected"], gross["selection_rank"]), (True, 1))

    def test_probe_arithmetic_equals_the_sdk_rows_including_nulls_and_nonterminating_ratios(self):
        def edit(rows, ids):
            f0, f1, f2 = ids
            for row in rows:
                cell = (row["sizing"], row["confirm_ms"], row["arrival_ms"], row["sequencing"])
                if row["episode_id"] == f1 and cell == ("edge", 500, 500, "simultaneous"):
                    row["decision"]["steps"], row["matched_steps"], row["value"], row["status"] = "3", "1", None, "filled"
                if row["episode_id"] == f2 and cell == ("edge", 500, 500, "simultaneous"):
                    row.update(status="not_confirmed", matched_steps="0", value=None, leg_loss_gross=None)
                if row["episode_id"] == f2 and cell == ("t10", 0, 100, "slow_first"):
                    row["decision"]["steps"], row["matched_steps"] = "0", "0"
                if row["episode_id"] == f0 and cell == ("t10", 0, 100, "slow_first"):
                    row["leg_loss_gross"] = None
                if row["episode_id"] == f0 and cell == ("t10", 0, 250, "slow_first"):
                    row["value"], row["leg_loss_gross"] = str(SCALE // 1000), str(SCALE // 200)
            return rows
        with tempfile.TemporaryDirectory() as tmp:
            key = Path(tmp).resolve() / "results" / "aaaaaaaaaaaaaaaa"
            key.mkdir(parents=True)
            corpus_result(key, OK, before_commit=lambda s: prepare(s, probe_edit=edit))
            events, _, _ = discover([key], CONFIG)
            rows = extract.extract_event(events[0], CONFIG, AGG)
            step = Fraction("0.01")
            raw = list(Files(events[0].output("cross")).lines("probes.ndjson"))
        probes = by(rows["probes"], "episode_id", "sizing", "confirm_ms", "arrival_ms", "sequencing")
        self.assertEqual(len(probes), len(raw))
        for row in raw:
            key_ = (row["episode_id"], row["sizing"], row["confirm_ms"], row["arrival_ms"], row["sequencing"])
            got = probes[key_]
            matched = None if row["matched_steps"] is None else int(row["matched_steps"]) * step
            decision = None if row["decision"] is None else int(row["decision"]["steps"]) * step
            value = None if row["value"] is None else Fraction(int(row["value"]), SCALE)
            loss = None if row["leg_loss_gross"] is None else Fraction(int(row["leg_loss_gross"]), SCALE)
            ratio = None if matched is None or not decision else matched / decision
            after = None if value is None else value - (loss or 0)
            self.assertEqual(got["fill_ratio_exact"], None if ratio is None else realism.exact_ratio(ratio), key_)
            self.assertEqual(got["net_after_loss_exact"], None if after is None else realism.exact_ratio(after), key_)
        f0, f1, f2 = [r for r in rows["episodes"] if r["kind"] == "net"]
        refs = {r["start_ns"]: r for r in rows["episodes"] if r["kind"] == "net"}
        ref1, ref2 = refs[T0 + 40 * S + 100_000_000], refs[T0 + 100 * S]
        self.assertEqual((ref1["ref_status"], ref1["ref_fill_ratio_exact"], ref1["ref_net_after_loss_exact"],
                          ref1["ref_executed_exact"]), ("filled", "1/3", None, None))
        self.assertEqual((ref2["ref_status"], ref2["ref_fill_ratio_exact"], ref2["ref_net_after_loss_exact"],
                          ref2["ref_executed_exact"]), ("not_confirmed", "0", None, "0"))
        by_cell = {(r["episode_id"], r["sizing"], r["confirm_ms"], r["arrival_ms"], r["sequencing"]): r
                   for r in rows["probes"]}
        zero = next(r for k, r in by_cell.items() if k[0] == f2["episode_id"] and k[1:] == ("t10", 0, 100, "slow_first"))
        self.assertEqual((zero["decision_sets_exact"], zero["fill_ratio_exact"]), ("0", None))
        no_loss = next(r for k, r in by_cell.items() if k[0] == f0["episode_id"] and k[1:] == ("t10", 0, 100, "slow_first"))
        self.assertEqual((no_loss["leg_loss_gross_exact"], no_loss["value_exact"], no_loss["net_after_loss_exact"]),
                         (None, "0.01", "0.01"))
        loss = next(r for k, r in by_cell.items() if k[0] == f0["episode_id"] and k[1:] == ("t10", 0, 250, "slow_first"))
        self.assertEqual(loss["net_after_loss_exact"], "-0.004")

    def test_arithmetic_helpers(self):
        self.assertEqual(extract.fill_ratio("1", "3"), "1/3")
        self.assertEqual(extract.fill_ratio("0", "3"), "0")
        self.assertIsNone(extract.fill_ratio("1", "0"))
        self.assertIsNone(extract.fill_ratio(None, "3"))
        self.assertIsNone(extract.fill_ratio("1", None))
        self.assertEqual(extract.net_after_loss("0.01", "0.005"), "0.005")
        self.assertEqual(extract.net_after_loss("0.01", None), "0.01")
        self.assertIsNone(extract.net_after_loss(None, "0.005"))
        self.assertEqual(extract.net_after_loss("1/3", "1/6"), "1/6")
        for status, want in (("filled", "7"), ("partial", "7"), ("not_confirmed", "0"), ("decision_untradeable", "0"),
                             ("unusable", None), ("censored", None)):
            self.assertEqual(extract.executed(status, "7"), want, status)

    def test_an_empty_probe_charges_its_one_sided_leg_loss(self):
        # `empty` means no complete set matched (EXECUTION_DELAY_V1 §2.5), not that
        # nothing traded: a simultaneous probe can fill one leg and unwind it at a loss.
        self.assertEqual(extract.executed("empty", "-0.004"), "-0.004")
        self.assertEqual(extract.executed("empty", "0"), "0")
        self.assertIsNone(extract.executed("empty", None))

    def test_reference_cell_missing_from_the_probe_policy_is_a_visible_lens_state(self):
        def thin(rows, ids):
            return [r for r in rows if r["arrival_ms"] != 500]

        def policy(probes):
            probes["arrival_ms"] = [100, 250, 1000, 2000]
        with tempfile.TemporaryDirectory() as tmp:
            key = Path(tmp).resolve() / "results" / "aaaaaaaaaaaaaaaa"
            key.mkdir(parents=True)
            corpus_result(key, OK, before_commit=lambda s: prepare(s, probe_edit=thin, policy_edit=policy))
            (event,), _, _ = discover([key], CONFIG)
            rows = extract.extract_event(event, CONFIG, AGG)
        lens = by(rows["event_lenses"], "lens")["cross"]
        self.assertEqual((lens["state"], lens["net_episodes"], lens["probes_state"]), ("reference_unavailable", 3, "ok"))
        self.assertIn("arrival_ms=500", lens["reason"])
        nets = [r for r in rows["episodes"] if r["kind"] == "net"]
        self.assertEqual(len(nets), 3)
        self.assertTrue(all(r["ref_status"] is None and r["ref_executed_exact"] is None for r in nets))
        self.assertEqual(len(rows["probes"]), 3 * 48)    # the probes themselves stay

    def test_the_overlay_hook_is_optional_and_sees_every_row(self):
        events, _, _ = discover([self.key], CONFIG)
        event = next(e for e in events if e.bundle_id == OK)
        books = Files(event.output("profile")).document("summary.json", 1 << 20)["transition_books"]
        seen = []
        plain = overlays.episode_intervals(event.output("cross"), "cross", CONFIG["lenses"]["cross"], books)
        hooked = overlays.episode_intervals(event.output("cross"), "cross", CONFIG["lenses"]["cross"], books,
                                            on_row=lambda row, descriptor, item: seen.append((row, descriptor, item)))
        self.assertEqual(plain, hooked)
        self.assertEqual(len(seen), 4)
        self.assertEqual(seen[0][0]["maxima"]["gap_net"], str(-10 ** 34))
        self.assertEqual(len(seen[0][1]["mask_legs"]), 2)


# ---------------------------------------------------------------- selection

def make(lens, name, kind, start, end, legs="x", executed=None, quantity=None, net=None):
    return {"lens": lens, "episode_id": name, "kind": kind, "start_ns": start, "end_ns": end, "legs_key": legs,
            "duration_ns": end - start, "ref_executed_exact": executed, "quantity_exact": quantity, "net_exact": net,
            "selected": None, "selection_rank": None, "displaced_by": None}


def outcome(rows):
    return {r["episode_id"]: (r["selected"], r["selection_rank"], r["displaced_by"]) for r in rows}


def naive(rows, order):
    """The definition, quadratically: visit best first, select unless it conflicts with a selected one."""
    chosen = []
    for row in sorted(rows, key=lambda r: select.priority(r, {n: i for i, n in enumerate(order)})):
        keys = set(row["legs_key"].split(","))
        if not any(c["kind"] == row["kind"] and c["start_ns"] < row["end_ns"] and row["start_ns"] < c["end_ns"]
                   and keys & set(c["legs_key"].split(",")) for c in chosen):
            chosen.append(row)
    return {r["episode_id"] for r in chosen}


class SelectTest(unittest.TestCase):
    ORDER = ["cross", "multi"]

    def run_select(self, rows):
        select.select_episodes(rows, self.ORDER)
        return outcome(rows)

    def test_a_chain_keeps_both_ends(self):
        a = make("cross", "A", "net", 0, 10, quantity="5")
        b = make("cross", "B", "net", 5, 15, quantity="4")
        c = make("cross", "C", "net", 12, 20, quantity="3")
        self.assertEqual(self.run_select([c, b, a]), {"A": (True, 1, None), "B": (False, 2, "A"),
                                                       "C": (True, 3, None)})

    def test_depth_breaks_a_tie_and_net_then_duration_follow(self):
        rows = [make("cross", "shallow", "net", 0, 100, quantity="1"), make("cross", "deep", "net", 50, 60, quantity="2")]
        self.assertEqual(self.run_select(rows)["deep"][0:2], (True, 1))
        rows = [make("cross", "low", "net", 0, 10, quantity="1", net="1"),
                make("cross", "high", "net", 5, 9, quantity="1", net="2")]
        self.assertEqual(self.run_select(rows)["high"][0], True)
        rows = [make("cross", "short", "net", 0, 10, quantity="1", net="1"),
                make("cross", "long", "net", 5, 30, quantity="1", net="1")]
        self.assertEqual(self.run_select(rows), {"short": (False, 2, "long"), "long": (True, 1, None)})

    def test_executed_first_and_null_ranks_below_zero(self):
        rows = [make("cross", "null", "net", 0, 10, executed=None, quantity="100"),
                make("cross", "zero", "net", 5, 9, executed="0", quantity="1"),
                make("cross", "neg", "net", 6, 8, executed="-1", quantity="1")]
        out = self.run_select(rows)
        self.assertEqual([k for k, v in sorted(out.items(), key=lambda kv: kv[1][1])], ["zero", "neg", "null"])
        self.assertEqual(out["zero"], (True, 1, None))
        self.assertEqual(out["neg"], (False, 2, "zero"))
        self.assertEqual(out["null"], (False, 3, "zero"))

    def test_conflict_across_two_lenses_and_lens_order_breaks_the_last_tie(self):
        rows = [make("multi", "m", "net", 0, 10), make("cross", "c", "net", 0, 10)]
        self.assertEqual(self.run_select(rows), {"c": (True, 1, None), "m": (False, 2, "c")})
        rows = [make("multi", "m", "net", 0, 10, quantity="9"), make("cross", "c", "net", 5, 15, quantity="1")]
        self.assertEqual(self.run_select(rows)["c"], (False, 2, "m"))

    def test_no_conflict_between_gross_and_net_disjoint_legs_or_touching_intervals(self):
        rows = [make("cross", "g", "gross", 0, 10), make("cross", "n", "net", 0, 10),
                make("cross", "other", "net", 0, 10, legs="y"), make("cross", "after", "net", 10, 20)]
        out = self.run_select(rows)
        self.assertTrue(all(v[0] for v in out.values()), out)

    def test_ranks_are_per_kind_and_gross_ranks_by_duration(self):
        rows = [make("cross", "g1", "gross", 0, 5), make("cross", "g2", "gross", 3, 30), make("cross", "n", "net", 0, 5)]
        out = self.run_select(rows)
        self.assertEqual((out["g2"], out["g1"], out["n"]), ((True, 1, None), (False, 2, "g2"), (True, 1, None)))

    def test_multi_leg_overlap_and_an_empty_interval(self):
        rows = [make("cross", "ab", "net", 0, 10, legs="a,b", quantity="3"),
                make("cross", "bc", "net", 2, 8, legs="b,c", quantity="2"),
                make("cross", "c", "net", 3, 5, legs="c", quantity="1"),
                make("cross", "empty", "net", 4, 4, legs="a", quantity="0")]
        self.assertEqual(self.run_select(rows), {"ab": (True, 1, None), "bc": (False, 2, "ab"),
                                                  "c": (True, 3, None), "empty": (True, 4, None)})

    def test_matches_the_quadratic_definition_and_scales(self):
        rng = random.Random(7)
        for _ in range(20):
            rows = [make(rng.choice(self.ORDER), f"e{i}", rng.choice(["gross", "net"]), start := rng.randrange(200),
                         start + rng.randrange(1, 40), legs=",".join(sorted(rng.sample("abcde", rng.randrange(1, 3)))),
                         executed=rng.choice([None, "0", "1/3", "2"]), quantity=rng.choice([None, "1", "5"]))
                    for i in range(120)]
            expected = naive(rows, self.ORDER)
            select.select_episodes(rows, self.ORDER)
            self.assertEqual({r["episode_id"] for r in rows if r["selected"]}, expected)
            for kind in ("gross", "net"):
                self.assertEqual(sorted(r["selection_rank"] for r in rows if r["kind"] == kind),
                                 list(range(1, 1 + sum(r["kind"] == kind for r in rows))))
        big = [make("cross", f"e{i}", "net", i * 3, i * 3 + 7, legs="a,b", quantity=str(i % 7)) for i in range(12_000)]
        select.select_episodes(big, self.ORDER)
        self.assertEqual(len({r["selection_rank"] for r in big}), 12_000)
        self.assertTrue(any(r["selected"] for r in big))


# ---------------------------------------------------------------- config, pipeline

class ConfigTest(unittest.TestCase):
    def edit(self, **changes):
        value = json.loads((ROOT / "configs" / "research_aggregates.json").read_text())
        value.update(changes)
        return aggregate_config.validate(value, CONFIG)

    def test_the_committed_config_is_valid_and_closed(self):
        self.assertEqual(aggregate_config.sha256(AGG), aggregate_config.sha256(json.loads(json.dumps(AGG))))
        with self.assertRaises(ResearchError):
            self.edit(extra=1)
        value = dict(AGG)
        del value["percentiles"]
        with self.assertRaises(ResearchError):
            aggregate_config.validate(value, CONFIG)

    def test_lenses_must_be_known_episode_lenses(self):
        for lenses in (["nope"], ["profile"], [], ["cross", "cross"]):
            with self.assertRaises(ResearchError, msg=lenses):
                self.edit(lenses=lenses)

    def test_percentiles_are_decimal_strings_strictly_between_zero_and_one(self):
        for bad in (["1"], ["0"], [0.9], ["abc"], ["1.5"], [], ["-0.1"], ["nan"]):
            with self.assertRaises(ResearchError, msg=bad):
                self.edit(percentiles=bad)
        self.assertEqual(self.edit(percentiles=["0.5", "0.999"])["percentiles"], ["0.5", "0.999"])

    def test_reference_probe_and_thresholds(self):
        for bad in ({"sizing": "edge", "confirm_ms": 500, "arrival_ms": 500, "sequencing": "other"},
                    {"sizing": "edge", "confirm_ms": -1, "arrival_ms": 500, "sequencing": "simultaneous"},
                    {"sizing": "edge", "confirm_ms": 500, "arrival_ms": 500}):
            with self.assertRaises(ResearchError):
                self.edit(reference_probe=bad)
        with self.assertRaises(ResearchError):
            self.edit(duration_thresholds_ms=[10, 10])


def fake_views(documents=None):
    module = types.ModuleType("replay.research.aggregate.views")
    module.build_views = mock.Mock(return_value={"demo": {"view": "demo"}} if documents is None else documents)
    return module


@contextlib.contextmanager
def patched_views(module=None):
    module = module or fake_views()
    package = sys.modules["replay.research.aggregate"]
    with mock.patch.dict(sys.modules, {"replay.research.aggregate.views": module}), \
            mock.patch.object(package, "views", module, create=True):
        yield module


def run_aggregate(keys, out, *, jobs=1):
    with patched_views():
        return pipeline.aggregate(keys, out, CONFIG, AGG, results_root=Path(keys[0]).parent, prefer_later=True,
                                  jobs=jobs, log=lambda line: None)


class PipelineTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name).resolve()
        self.results = self.root / "results"
        self.key = self.results / "aaaaaaaaaaaaaaaa"
        self.key.mkdir(parents=True)
        corpus_result(self.key, OK, before_commit=prepare, context_edit=with_relationships())
        corpus_result(self.key, BARE, context=False, before_commit=add_execution_evidence)
        corpus_result(self.key, NOPROF, excluded=("profile",), groups=("cross",))

    def tearDown(self):
        self._tmp.cleanup()

    def counted(self, out, keys=None, **kwargs):
        with mock.patch.object(extract, "extract_event", wraps=extract.extract_event) as spy:
            result = run_aggregate(keys or [self.key], out, **kwargs)
        return result, spy.call_count

    def test_version_layout_manifest_and_pointer(self):
        out = self.root / "out"
        (version, failures, states), calls = self.counted(out)
        self.assertEqual((failures, states, calls), ([], {"no_profile": 1, "ok": 2}, 3))
        pointer = read_json(out / "current.json")
        self.assertEqual(pointer["version"], version)
        manifest = read_json(out / pointer["manifest_key"])
        self.assertEqual(manifest["version"], version)
        self.assertEqual(manifest["aggregates_manifest_version"], 1)
        self.assertEqual(manifest["config"], AGG)
        self.assertEqual(sorted(manifest["facts"]), sorted(facts.TABLES))
        self.assertEqual(sorted(manifest["fragments"]), [OK, BARE, NOPROF])
        self.assertEqual(set(manifest["fragments"][OK]), {"fragment_sha", "state"})
        self.assertNotIn("reused", json.dumps(manifest))
        self.assertEqual(manifest["views"]["demo"]["path"], "views/demo.json")
        for name, entry in manifest["facts"].items():
            path = out / version / entry["path"]
            self.assertEqual({k: v for k, v in aggregate_manifest_identity(path).items()},
                             {"sha256": entry["sha256"], "byte_length": entry["byte_length"]})
            self.assertEqual(facts.read(path, name).num_rows, entry["rows"])
        hashed = {k: v for k, v in manifest.items() if k != "version"}
        self.assertEqual(hashlib.sha256(pipeline.dumps(hashed)).hexdigest()[:16], version)
        events = facts.read(out / version / "facts" / "events.parquet", "events").to_pylist()
        self.assertEqual([(e["bundle_id"], e["state"]) for e in events],
                         [(OK, "ok"), (BARE, "ok"), (NOPROF, "no_profile")])
        self.assertTrue(all(e["corpus_key"] == "aaaaaaaaaaaaaaaa" + "0" * 48 and e["key_prefix"] == "aaaaaaaaaaaaaaaa"
                            for e in events))

    def test_views_receive_the_facts_and_the_core_manifest(self):
        out, seen = self.root / "out", []

        def build(directory, core):
            seen.append(all((directory / "facts" / f"{name}.parquet").is_file() for name in facts.TABLES))
            return {}
        module = fake_views()
        module.build_views.side_effect = build
        with patched_views(module):
            pipeline.aggregate([self.key], out, CONFIG, AGG, results_root=self.results, prefer_later=True,
                               log=lambda line: None)
        self.assertEqual(seen, [True])
        (directory, core), _ = module.build_views.call_args
        self.assertNotIn("views", core)
        self.assertNotIn("version", core)
        self.assertEqual(set(core), {"aggregates_manifest_version", "config", "config_sha256", "research_config_sha256",
                                     "inputs", "superseded", "fragments", "facts"})

    def test_unchanged_events_are_reused_and_the_rerun_is_identical(self):
        out = self.root / "out"
        (version, _, _), first = self.counted(out)
        (again, _, _), second = self.counted(out)
        self.assertEqual((first, second, again), (3, 0, version))
        self.assertEqual(len(list((out / "fragments" / OK).iterdir())), 1)

    def test_check_json_does_not_block_a_rerun(self):
        out = self.root / "out"
        version = run_aggregate([self.key], out)[0]
        (out / version / "check.json").write_text("{}")
        self.assertEqual(run_aggregate([self.key], out)[0], version)

    def test_a_recommitted_event_is_extracted_again_and_only_it(self):
        out = self.root / "out"
        version, _, _ = run_aggregate([self.key], out)
        shutil.rmtree(self.key / BARE)
        corpus_result(self.key, BARE, context=False, before_commit=add_execution_evidence,
                      episodes=[__import__("replay.tests.research_fixtures", fromlist=["x"]).episode(
                          T0 + 50 * S, T0 + 51 * S, 0, kind="gross")])
        (again, _, _), calls = self.counted(out)
        self.assertEqual(calls, 1)
        self.assertNotEqual(again, version)
        self.assertEqual(len(list((out / "fragments" / BARE).iterdir())), 2)
        self.assertTrue((out / version).is_dir())    # the earlier version is untouched

    def test_the_corpus_key_is_not_part_of_the_fragment(self):
        out = self.root / "out"
        version, _, _ = run_aggregate([self.key], out)
        other = self.results / "bbbbbbbbbbbbbbbb"
        other.mkdir()
        corpus_result(other, OK, before_commit=prepare, context_edit=with_relationships())
        corpus_result(other, BARE, context=False, before_commit=add_execution_evidence)
        corpus_result(other, NOPROF, excluded=("profile",), groups=("cross",))
        (again, _, _), calls = self.counted(out, [other])
        self.assertEqual(calls, 0)
        events = facts.read(out / again / "facts" / "events.parquet", "events").to_pylist()
        self.assertEqual({e["key_prefix"] for e in events}, {"bbbbbbbbbbbbbbbb"})
        self.assertNotEqual(again, version)   # the manifest names the new inputs

    def test_a_tampered_fragment_fails_verification(self):
        out = self.root / "out"
        run_aggregate([self.key], out)
        (fragment,) = (out / "fragments" / OK).iterdir()
        with (fragment / "episodes.parquet").open("ab") as handle:
            handle.write(b"x")
        with self.assertRaisesRegex(ResearchError, "episodes.parquet differs from its identity"):
            run_aggregate([self.key], out)
        (out / "fragments" / OK / fragment.name / "episodes.parquet").unlink()
        with self.assertRaises(ResearchError):
            run_aggregate([self.key], out)

    def test_a_fragment_must_hash_to_its_name(self):
        out = self.root / "out"
        run_aggregate([self.key], out)
        (fragment,) = (out / "fragments" / OK).iterdir()
        document = read_json(fragment / "fragment.json")
        document["inputs"]["extractor_version"] = 99
        (fragment / "fragment.json").write_bytes(pipeline.dumps(document))
        with self.assertRaisesRegex(ResearchError, "inputs do not hash"):
            run_aggregate([self.key], out)

    def test_a_failed_extraction_is_visible_in_the_version_and_not_cached(self):
        corpus_result(self.key, BROKEN, before_commit=break_episodes)
        out = self.root / "out"
        (version, failures, states), _ = self.counted(out)
        self.assertEqual(states, {"extract_failed": 1, "no_profile": 1, "ok": 2})
        self.assertEqual([b for b, _ in failures], [BROKEN])
        self.assertFalse((out / "fragments" / BROKEN).exists())
        events = {e["bundle_id"]: e for e in facts.read(out / version / "facts" / "events.parquet",
                                                         "events").to_pylist()}
        self.assertEqual(events[BROKEN]["state"], "extract_failed")
        self.assertEqual(events[BROKEN]["corpus_key"], "aaaaaaaaaaaaaaaa" + "0" * 48)
        lenses = [r for r in facts.read(out / version / "facts" / "event_lenses.parquet",
                                        "event_lenses").to_pylist() if r["bundle_id"] == BROKEN]
        self.assertEqual(len(lenses), len(AGG["lenses"]))
        again, calls = self.counted(out)
        self.assertEqual((calls, again[0]), (1, version))   # extracted again, same result

    def test_identical_output_in_a_fresh_directory(self):
        one, two = self.root / "one", self.root / "two"
        version = run_aggregate([self.key], one)[0]
        self.assertEqual(run_aggregate([self.key], two)[0], version)
        for name in facts.TABLES:
            self.assertEqual((one / version / "facts" / f"{name}.parquet").read_bytes(),
                             (two / version / "facts" / f"{name}.parquet").read_bytes(), name)

    def test_jobs_two_equals_jobs_one(self):
        one, two = self.root / "one", self.root / "two"
        version = run_aggregate([self.key], one, jobs=1)[0]
        self.assertEqual(run_aggregate([self.key], two, jobs=2)[0], version)
        for relative in ("manifest.json", *(f"facts/{n}.parquet" for n in facts.TABLES)):
            self.assertEqual((one / version / relative).read_bytes(), (two / version / relative).read_bytes(), relative)

    def test_the_streamed_parquet_equals_the_single_table_writer(self):
        rows = [{"bundle_id": f"b{i % 7}", "lens": "cross", "episode_id": f"e{i}", "sizing": "edge", "confirm_ms": i,
                 "arrival_ms": 5, "sequencing": "simultaneous", "status": "filled", "matched_sets_exact": "1/3",
                 "decision_sets_exact": None, "fill_ratio_exact": "0.5", "value_exact": None,
                 "leg_loss_gross_exact": "0.1", "net_after_loss_exact": None, "value_unit": "USD",
                 "decision_edge_per_set_exact": "0.02", "decision_edge_state": "ok"} for i in range(150_000)]
        whole = facts.table(rows, "probes")
        path = self.root / "probes.parquet"
        writer = pipeline._Table(path, facts.SCHEMAS["probes"])
        for first in range(0, 150_000, 40_000):
            writer.add(whole.slice(first, 40_000))
        writer.close()
        self.assertEqual(path.read_bytes(), facts.parquet_bytes(whole))
        self.assertEqual(writer.rows, 150_000)

    def test_cli_exit_codes_and_the_checker_command(self):
        out = self.root / "cli"
        argv = ["aggregate", "--prefer-later", "--results-root", str(self.results), str(self.key), "--out", str(out)]
        with patched_views(), contextlib.redirect_stdout(io.StringIO()) as stdout, \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(argv), 0)
            report = json.loads(stdout.getvalue())
            self.assertEqual(report["events_by_state"], {"no_profile": 1, "ok": 2})
            corpus_result(self.key, BROKEN, before_commit=break_episodes)
            self.assertEqual(main(argv + ["--jobs", "1"]), 1)
        with mock.patch("replay.research.__main__.subprocess.run") as run:
            run.return_value = mock.Mock(returncode=3)
            self.assertEqual(main(["aggregate-check", str(out / report["version"])]), 3)
        (command,), kwargs = run.call_args
        self.assertEqual(command[0], sys.executable)
        self.assertTrue(command[1].endswith("scripts/research_aggregate_check.py"))


def aggregate_manifest_identity(path):
    from replay.research.jsonio import file_identity
    return file_identity(path)


if __name__ == "__main__":
    unittest.main()
