"""Tests for scripts/research_aggregate_check.py on a hand-built two-event version directory.

Every expected view value below was computed by hand from the fixture (see the comments),
not by the checker or by the views stage.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import shutil
import tempfile
import unittest
from fractions import Fraction
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


facts = _load("_test_facts", ROOT / "replay" / "research" / "aggregate" / "facts.py")
checker = _load("_test_research_aggregate_check", ROOT / "scripts" / "research_aggregate_check.py")

VERSION = "v-test"
CONFIG_SHA = "ab" * 32
CONFIG = {"aggregates_version": 2, "decided": {"high": "0.97", "low": "0.03", "deciding_window_ms": 600000},
          "lenses": ["cross", "complement"],
          "reference_probe": {"sizing": "edge", "confirm_ms": 500, "arrival_ms": 500, "sequencing": "simultaneous"},
          "duration_thresholds_ms": [1000, 10000], "top_pairs_per_class": 2,
          "percentiles": ["0.75", "0.9", "0.99"]}
S = 10**9
H = 36 * 10**11


def row(name, **kw):
    out = {n: None for n in facts.SCHEMAS[name].names}
    out.update(kw)
    return out


def x(plain, **exact):
    """Row dict with exact statistics: each name -> exact string, adds the float display column."""
    out = dict(plain)
    for name, s in exact.items():
        out[name + "_exact"] = s
        out[name] = None if s is None else float(Fraction(s))
    return out


def ep(eid, lens, kind, start, end, legs, mset, vp, mt, **kw):
    base = dict(bundle_id="b1", lens=lens, episode_id=eid, kind=kind, start_ns=start, end_ns=end,
                duration_ns=end - start, censored=False, legs_key=legs, market_set=mset, venue_pair=vp,
                market_types=mt, settlement_review=False, selected=True, selection_rank=1,
                phase="in_play", pairing_class="series_moneyline")
    base.update(kw)
    return row("episodes", **base)


def tables():
    t = {}
    ev = dict(corpus_key="k", key_prefix="run2", message=None)
    t["events"] = [
        row("events", bundle_id="b1", state="ok", context_state="ok", game="lol", title="T1",
            period_basis="scheduled_start", event_date="2026-01-01", event_week="2026-W01", **ev),
        row("events", bundle_id="b2", state="ok", context_state="ok", game="lol", title="T2",
            period_basis="scheduled_start", event_date="2026-01-02", event_week="2026-W01", **ev),
        row("events", bundle_id="b3", state="extract_failed", context_state="missing", message="bound", **{
            "corpus_key": "k", "key_prefix": "run2"}),
    ]
    t["event_lenses"] = [
        row("event_lenses", bundle_id="b1", lens="cross", state="ok"),
        row("event_lenses", bundle_id="b1", lens="complement", state="ok"),
        row("event_lenses", bundle_id="b2", lens="cross", state="ok"),
        row("event_lenses", bundle_id="b2", lens="complement", state="failed", reason="boom"),
    ]
    t["books"] = ([row("books", bundle_id="b1", book=i, profile_state="ok") for i in range(3)]
                  + [row("books", bundle_id="b1", book=3, profile_state="missing")]
                  + [row("books", bundle_id="b2", book=i, profile_state="ok") for i in range(2)])
    t["markets"] = [
        row("markets", bundle_id="b1", market_id="m1", market_type="series_moneyline", two_sided_ns=H, availability_state="ok"),
        row("markets", bundle_id="b1", market_id="m2", market_type="series_moneyline", two_sided_ns=2 * H, availability_state="ok"),
        row("markets", bundle_id="b1", market_id="m3", market_type="map_winner", two_sided_ns=H, availability_state="missing"),
        row("markets", bundle_id="b2", market_id="m4", market_type="series_moneyline", two_sided_ns=H, availability_state="ok"),
        row("markets", bundle_id="b2", market_id="m5", market_type="series_moneyline", two_sided_ns=H, availability_state="ok"),
    ]
    rel = dict(coverage="full", scope="event", same_venue=False)
    t["relations"] = [
        row("relations", bundle_id="b1", left="m1#a", right="m2#a", relationship="IDENTITY", state="ok", **rel),
        row("relations", bundle_id="b1", left="m1#a", right="m2#b", relationship="MUTUAL_EXCLUSION", state="ok", **rel),
        row("relations", bundle_id="b1", left="m1#b", right="m2#b", relationship="IDENTITY", state="conflict", **rel),
        row("relations", bundle_id="b2", left="m4#a", right="m5#a", relationship="IDENTITY", state="ok", **rel),
    ]
    kp = "kalshi+polymarket"
    sm, mw = "series_moneyline", "map_winner+series_moneyline"
    t["market_sets"] = [
        row("market_sets", bundle_id="b1", market_set="m1,m2", market_count=2, market_types=sm, venue_pair=kp,
            relations=["IDENTITY", "MUTUAL_EXCLUSION"], joint_usable_ns=100 * S, joint_state="ok"),
        row("market_sets", bundle_id="b1", market_set="m2,m3", market_count=2, market_types=mw, venue_pair="polymarket",
            relations=[], joint_usable_ns=None, joint_state="missing"),
        row("market_sets", bundle_id="b2", market_set="m4,m5", market_count=2, market_types=sm, venue_pair=kp,
            relations=["IDENTITY"], joint_usable_ns=50 * S, joint_state="ok"),
    ]
    A, E = "A|yes,B|yes", "E|yes,F|yes"
    t["episodes"] = [
        # gross, b1 set m1,m2: g1 [0,10s) and g2 [5s,20s) overlap on A,B; g2 is longer so it is selected
        ep("g1", "cross", "gross", 0, 10 * S, A, "m1,m2", kp, sm, gap_gross_max_exact="0.02",
           selected=False, selection_rank=2, displaced_by="g2"),
        ep("g2", "cross", "gross", 5 * S, 20 * S, A, "m1,m2", kp, sm, gap_gross_max_exact="0.05", selection_rank=1),
        ep("g3", "complement", "gross", 30 * S, 31 * S, "C|yes,D|yes", "m1,m2", kp, sm,
           gap_gross_max_exact="0.01", selection_rank=3),
        # net: n1 beats n2 on known execution; n2 and n3 both unknown, n2 has more depth
        ep("n1", "cross", "net", 2 * S, 8 * S, A, "m1,m2", kp, sm, net_exact="5", quantity_exact="100",
           edge_per_set_exact="0.05", ref_status="filled", ref_executed_exact="4.5", selection_rank=1),
        ep("n2", "cross", "net", 4 * S, 6 * S, A, "m1,m2", kp, sm, net_exact="1", quantity_exact="10",
           edge_per_set_exact="0.1", ref_status="unusable", selected=False, selection_rank=2, displaced_by="n1"),
        ep("n3", "complement", "net", 40 * S, 41 * S, E, "m2,m3", "polymarket", mw, net_exact="2",
           quantity_exact="6", edge_per_set_exact="1/3", ref_status="unusable", settlement_review=True,
           selection_rank=3),
        ep("g4", "cross", "gross", 0, 4 * S, "G|yes,H|yes", "m4,m5", kp, sm, bundle_id="b2",
           gap_gross_max_exact="0.5"),
        ep("n5", "cross", "net", 1 * S, 3 * S, "G|yes,H|yes", "m4,m5", kp, sm, bundle_id="b2", censored=True,
           net_exact="3", quantity_exact="20", edge_per_set_exact="0.15", ref_status="partial",
           ref_executed_exact="2.5"),
    ]
    for name in ("episode_legs", "probes"):
        t[name] = []
    return t


def pair(plain, **exact):
    return x(plain, **exact)


def pairs_view():
    return [
        pair(dict(bundle_id="b1", title="T1", event_date="2026-01-01", game="lol", market_set="m1,m2",
                  market_types="series_moneyline", relations=["IDENTITY", "MUTUAL_EXCLUSION"],
                  venue_pair="kalshi+polymarket", market_count=2, lenses=["complement", "cross"],
                  gross_episodes=3, gross_selected=2, gross_unselected=1, net_episodes=2, net_selected=1,
                  net_unselected=1, executed_unknown=0,
                  settlement_review_net=0),
             # union of g1,g2 = [0,20s), g3 = 1s -> 21s; share 21/100; median of .01 .02 .05 = .02
             joint_usable_s="100", disagreement_s="21", disagreement_share="0.21", longest_gross_s="15",
             gap_gross_max="0.05", gap_gross_median="0.02", edge_s="6", net_sum="5", edge_per_set_median="0.05",
             executed_sum="4.5", settlement_review_net_sum="0"),
        pair(dict(bundle_id="b2", title="T2", event_date="2026-01-02", game="lol", market_set="m4,m5",
                  market_types="series_moneyline", relations=["IDENTITY"], venue_pair="kalshi+polymarket",
                  market_count=2, lenses=["cross"], gross_episodes=1, gross_selected=1, gross_unselected=0, net_episodes=1,
                  net_selected=1, net_unselected=0, executed_unknown=0, settlement_review_net=0),
             joint_usable_s="50", disagreement_s="4", disagreement_share="0.08", longest_gross_s="4",
             gap_gross_max="0.5", gap_gross_median="0.5", edge_s="2", net_sum="3", edge_per_set_median="0.15",
             executed_sum="2.5", settlement_review_net_sum="0"),
        pair(dict(bundle_id="b1", title="T1", event_date="2026-01-01", game="lol", market_set="m2,m3",
                  market_types="map_winner+series_moneyline", relations=[], venue_pair="polymarket",
                  market_count=2, lenses=["complement"], gross_episodes=0, gross_selected=0, gross_unselected=0, net_episodes=1,
                  net_selected=0, net_unselected=0, executed_unknown=0, settlement_review_net=1),
             joint_usable_s=None, disagreement_s="0", disagreement_share=None, longest_gross_s=None,
             gap_gross_max=None, gap_gross_median=None, edge_s="1", net_sum="0", edge_per_set_median=None,
             executed_sum="0", settlement_review_net_sum="2"),  # n3 is flagged: beside the money, not in it
    ]


def top(bundle, title, date, mset, share, dis, net):
    return x(dict(bundle_id=bundle, title=title, event_date=date, market_set=mset),
             disagreement_share=share, disagreement_s=dis, net_sum=net)


def classes_view():
    return [
        # pairs: shares .21 .08 -> median .145, nearest-rank p90 = 2nd of 2 = .21; pooled 25/150 = 1/6
        x(dict(game="lol", market_types="series_moneyline", venue_pair="kalshi+polymarket", pairs=2, events=2,
               net_selected=2, net_unselected=1, gross_selected=3, gross_unselected=1,  # n2; g2 g3 g4; g1
               executed_unknown=0, settlement_review_net=0,
               relations=["IDENTITY", "MUTUAL_EXCLUSION"],
               top_pairs=[top("b1", "T1", "2026-01-01", "m1,m2", "0.21", "21", "5"),
                          top("b2", "T2", "2026-01-02", "m4,m5", "0.08", "4", "3")]),
          joint_usable_h="1/24", disagreement_h="1/144", disagreement_share="1/6",
          pair_share_median="0.145", pair_share_p90="0.21",
          gross_duration_median_s="4",  # selected gross: 15 s, 1 s, 4 s
          gap_gross_median="0.035",  # .01 .02 .05 .5 -> mean of .02 and .05
          edge_h="1/450", net_sum="8", edge_per_set_median="0.1", executed_sum="7",
          settlement_review_net_sum="0"),
        x(dict(game="lol", market_types="map_winner+series_moneyline", venue_pair="polymarket", pairs=1,
               events=1, net_selected=0, net_unselected=0, gross_selected=0, gross_unselected=0,
               executed_unknown=0, settlement_review_net=1, relations=[],
               top_pairs=[]),  # its one pair has no known share, so it does not rank
          joint_usable_h="0", disagreement_h="0", disagreement_share=None, pair_share_median=None,
          pair_share_p90=None, gross_duration_median_s=None, gap_gross_median=None, edge_h="1/3600",
          net_sum="0", edge_per_set_median=None, executed_sum="0", settlement_review_net_sum="2"),
    ]


def period_row(kind, period, mt, events, **exact):
    plain = {k: exact.pop(k) for k in ("net_selected", "executed_unknown", "settlement_review_net",
                                       "gross_selected", "net_unselected", "gross_unselected")}
    plain.update(period_kind=kind, period=period, market_types=mt, events=events)
    return x(plain, **exact)


def period_view():
    mw, sm = "map_winner+series_moneyline", "series_moneyline"
    mw_vals = dict(market_hours="4", edge_per_set_median=None, edge_per_set_p90=None, net_sum="0",
                   net_per_market_hour="0", executed_sum="0", executed_per_market_hour="0", disagreement_h="0",
                   settlement_review_net_sum="2",
                   net_selected=0, executed_unknown=0, settlement_review_net=1, gross_selected=0,
                   net_unselected=0, gross_unselected=0)
    return [
        period_row("day", "2026-01-01", mw, 1, **mw_vals),
        period_row("day", "2026-01-01", sm, 1, market_hours="3", edge_per_set_median="0.05",
                   edge_per_set_p90="0.05", net_sum="5", net_per_market_hour="5/3", executed_sum="4.5",
                   executed_per_market_hour="1.5", disagreement_h="7/1200", settlement_review_net_sum="0", net_selected=1, executed_unknown=0,
                   settlement_review_net=0, gross_selected=2,
                   net_unselected=1, gross_unselected=1),
        period_row("day", "2026-01-02", sm, 1, market_hours="2", edge_per_set_median="0.15",
                   edge_per_set_p90="0.15", net_sum="3", net_per_market_hour="1.5", executed_sum="2.5",
                   executed_per_market_hour="1.25", disagreement_h="1/900", settlement_review_net_sum="0", net_selected=1, executed_unknown=0,
                   settlement_review_net=0, gross_selected=1,
                   net_unselected=0, gross_unselected=0),
        period_row("week", "2026-W01", mw, 1, **mw_vals),
        period_row("week", "2026-W01", sm, 2, market_hours="5", edge_per_set_median="0.1",
                   edge_per_set_p90="0.15", net_sum="8", net_per_market_hour="1.6", executed_sum="7",
                   executed_per_market_hour="1.4", disagreement_h="1/144", settlement_review_net_sum="0", net_selected=2, executed_unknown=0,
                   settlement_review_net=0, gross_selected=3,
                   net_unselected=1, gross_unselected=1),
    ]


def dur_row(vp, lens, kind, n, med, p75, p90, p99, mx, ge1, ge10, cens, ph, unknown):
    plain = {"venue_pair": vp, "lens": lens, "kind": kind, "episodes": n, "pair_hours_unknown": unknown,
             "share_ge": [x({"threshold_ms": 1000}, share=ge1), x({"threshold_ms": 10000}, share=ge10)]}
    return x(plain, duration_median_s=med, duration_p75_s=p75, duration_p90_s=p90, duration_p99_s=p99,
             duration_max_s=mx, censored_share=cens, pair_hours=ph)


def duration_view():
    kp = "kalshi+polymarket"
    return [
        # selected kp gross: g2 15 s, g4 4 s (cross); g3 1 s (complement)
        dur_row(kp, "all", "gross", 3, "4", "15", "15", "15", "15", "1", "1/3", "0", "1/24", 0),
        dur_row(kp, "complement", "gross", 1, "1", "1", "1", "1", "1", "1", "0", "0", "1/36", 0),
        dur_row(kp, "cross", "gross", 2, "9.5", "15", "15", "15", "15", "1", "0.5", "0", "1/24", 0),
        # selected kp net: n1 6 s, n5 2 s censored
        dur_row(kp, "all", "net", 2, "4", "6", "6", "6", "6", "1", "0", "0.5", "1/24", 0),
        dur_row(kp, "cross", "net", 2, "4", "6", "6", "6", "6", "1", "0", "0.5", "1/24", 0),
        dur_row("polymarket", "all", "net", 1, "1", "1", "1", "1", "1", "1", "0", "0", "0", 1),
        dur_row("polymarket", "complement", "net", 1, "1", "1", "1", "1", "1", "1", "0", "0", "0", 1),
    ]


def coverage_doc():
    return {
        "events_by_state": [{"state": "extract_failed", "count": 1}, {"state": "ok", "count": 2}],
        "events_by_series_decided_state": [{"series_decided_state": None, "count": 3}],
        "events_by_context_state": [{"context_state": "missing", "count": 1}, {"context_state": "ok", "count": 2}],
        "events_by_period_basis": [{"period_basis": "scheduled_start", "count": 2},
                                   {"period_basis": None, "count": 1}],
        "lenses_by_state": [{"lens": "complement", "state": "failed", "count": 1},
                            {"lens": "complement", "state": "ok", "count": 1},
                            {"lens": "cross", "state": "ok", "count": 2}],
        "books_by_profile_state": [{"profile_state": "missing", "count": 1}, {"profile_state": "ok", "count": 5}],
        "markets_by_availability_state": [{"availability_state": "missing", "count": 1},
                                          {"availability_state": "ok", "count": 4}],
        "market_sets_by_joint_state": [{"joint_state": "missing", "count": 1}, {"joint_state": "ok", "count": 2}],
        "episodes_by_kind_ref_status": [{"kind": "gross", "ref_status": None, "count": 4},
                                        {"kind": "net", "ref_status": "filled", "count": 1},
                                        {"kind": "net", "ref_status": "partial", "count": 1},
                                        {"kind": "net", "ref_status": "unusable", "count": 2}],
        # selected gross g2 g3 g4, unselected g1; selected net n1 n3 n5, unselected n2
        "episodes_by_kind_selection": [{"kind": "gross", "selected": 3, "unselected": 1},
                                       {"kind": "net", "selected": 3, "unselected": 1}],
        "relations_by_state": [{"state": "conflict", "count": 1}, {"state": "ok", "count": 3}],
        "superseded_by_state": [{"state": "failed", "count": 2}, {"state": "ok", "count": 1}],
    }


def population():
    return {"corpus_version": VERSION, "inputs": {"run2": 3}, "events_by_state": [{"state": "extract_failed", "count": 1}, {"state": "ok", "count": 2}],
            "event_date_range": ["2026-01-01", "2026-01-02"], "statement": checker.STATEMENT}


def sha_len(data):
    return hashlib.sha256(data).hexdigest(), len(data)


def write_version(base, edit_tables=None):
    base = Path(base)
    version_dir = base / VERSION
    (version_dir / "facts").mkdir(parents=True)
    (version_dir / "views").mkdir()
    t = tables()
    if edit_tables:
        edit_tables(t)
    manifest = {"config": CONFIG, "config_sha256": CONFIG_SHA, "inputs": [{"key_prefix": "run2", "bundles": 3}],
                "superseded": [{"key": "k0", "state": "failed"}, {"key": "k1", "state": "failed"},
                               {"key": "k2", "state": "ok"}], "facts": {}, "views": {}}
    for name in facts.SCHEMAS:
        table = facts.table(t[name], name)
        data = facts.parquet_bytes(table)
        (version_dir / "facts" / f"{name}.parquet").write_bytes(data)
        digest, size = sha_len(data)
        manifest["facts"][name] = {"path": f"facts/{name}.parquet", "sha256": digest, "byte_length": size,
                                   "rows": table.num_rows}
    views = {"sibling_pairs": pairs_view(), "sibling_disagreement": classes_view(), "edge_by_period": period_view(),
             "edge_by_phase": [
                 x(dict(lens="complement", pairing_class="series_moneyline", phase="in_play", episodes=1,
                        settlement_review_episodes=1), net_sum="0", settlement_review_net_sum="2",
                   ref_executed_sum="0", median_edge_per_set="1/3", median_duration_ms="1000"),
                 x(dict(lens="cross", pairing_class="series_moneyline", phase="in_play", episodes=2,
                        settlement_review_episodes=0), net_sum="8", settlement_review_net_sum="0",
                   ref_executed_sum="7", median_edge_per_set="0.1", median_duration_ms="4000")],
             "disagreement_duration_by_venue_pair": duration_view(), "coverage": []}
    for name, rows in views.items():
        doc = {"view": name, "view_version": 2, "config_sha256": CONFIG_SHA, "population": population(),
               "notes": ["n"], "rows": rows}
        if name == "coverage":
            doc["coverage"] = coverage_doc()
        data = json.dumps(doc, sort_keys=True).encode()
        (version_dir / "views" / f"{name}.json").write_bytes(data)
        digest, size = sha_len(data)
        manifest["views"][name] = {"path": f"views/{name}.json", "sha256": digest, "byte_length": size}
    (version_dir / "manifest.json").write_text(json.dumps(manifest))
    return version_dir


def rewrite_manifest_entry(version_dir, kind, name):
    manifest = json.loads((version_dir / "manifest.json").read_text())
    entry = manifest[kind][name]
    data = (version_dir / entry["path"]).read_bytes()
    entry["sha256"], entry["byte_length"] = sha_len(data)
    if kind == "facts":
        entry["rows"] = pq.ParquetFile(version_dir / entry["path"]).metadata.num_rows
    (version_dir / "manifest.json").write_text(json.dumps(manifest))


class AggregateCheckTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def check(self, version_dir):
        code = checker.main([str(version_dir)])
        return code, json.loads((version_dir / "check.json").read_text())

    def test_clean_version_passes(self):
        vd = write_version(self.tmp)
        code, report = self.check(vd)
        details = {k: v["mismatches"][:3] for k, v in report["views"].items() if not v["pass"]}
        self.assertEqual(details, {})
        self.assertEqual(report["facts_invariants"].get("pass"), True, report["facts_invariants"])
        self.assertTrue(report["files"]["pass"])
        self.assertEqual(report["check_version"], 1)
        self.assertEqual(code, 0)
        self.assertTrue(report["pass"])
        # the flagged selected net episode n3 (value 2) is in settlement_review_net_sum, not in net_sum
        flagged = json.loads((vd / "views" / "sibling_pairs.json").read_text())["rows"][2]
        self.assertEqual((flagged["settlement_review_net_sum_exact"], flagged["net_sum_exact"]), ("2", "0"))
        # a null key value stays JSON null in a coverage row, sorted last
        cov_text = (vd / "views" / "coverage.json").read_text()
        basis = json.loads(cov_text)["coverage"]["events_by_period_basis"]
        self.assertEqual(basis[-1], {"period_basis": None, "count": 1})
        self.assertIsNone(basis[-1]["period_basis"])
        self.assertFalse(list(vd.glob("check.json.tmp")))

    def test_tampered_view_value_fails_with_path(self):
        vd = write_version(self.tmp)
        path = vd / "views" / "sibling_pairs.json"
        doc = json.loads(path.read_text())
        doc["rows"][0]["net_sum_exact"] = "6"
        path.write_text(json.dumps(doc, sort_keys=True))
        rewrite_manifest_entry(vd, "views", "sibling_pairs")
        code, report = self.check(vd)
        self.assertEqual(code, 1)
        view = report["views"]["sibling_pairs"]
        self.assertFalse(view["pass"])
        self.assertEqual(view["mismatch_count"], 1)
        self.assertEqual(view["mismatches"][0], {"path": "rows[0].net_sum_exact", "expected": "5", "actual": "6"})
        self.assertTrue(report["views"]["coverage"]["pass"])
        self.assertTrue(report["files"]["pass"])

    def test_float_display_tolerance(self):
        vd = write_version(self.tmp)
        path = vd / "views" / "sibling_pairs.json"
        doc = json.loads(path.read_text())
        doc["rows"][0]["disagreement_share"] = 0.21 * (1 + 1e-13)
        path.write_text(json.dumps(doc, sort_keys=True))
        rewrite_manifest_entry(vd, "views", "sibling_pairs")
        code, report = self.check(vd)
        self.assertEqual(code, 0, report["views"]["sibling_pairs"])

    def test_tampered_facts_fail_identity(self):
        vd = write_version(self.tmp)
        with open(vd / "facts" / "episodes.parquet", "ab") as f:
            f.write(b"x")
        code, report = self.check(vd)
        self.assertEqual(code, 1)
        self.assertFalse(report["files"]["pass"])
        self.assertFalse(report["files"]["facts"]["episodes"]["pass"])
        self.assertTrue(report["files"]["facts"]["events"]["pass"])
        self.assertFalse(report["pass"])

    def test_tampered_phase_is_recomputed_from_distinct_leg_markets(self):
        def edit(t):
            t["events"][0].update(series_decided_ns=2*S, series_decided_state="decided", scheduled_start_ns=100*S)
            t["markets"][0].update(decided_ns=3*S, decided_state="decided")
            for leg in range(2):
                t["episode_legs"].append(row("episode_legs", bundle_id="b1", lens="cross", episode_id="n1",
                                             leg=leg, market_id="m1"))
        vd = write_version(self.tmp, edit)
        code, report = self.check(vd)
        self.assertEqual(code, 1)
        mismatches = report["phases"]["mismatches"]
        self.assertIn({"path": "b1/cross/n1.phase", "expected": "post_match", "actual": "in_play"}, mismatches)
        self.assertIn({"path": "b1/cross/n1.leg_decided_ns", "expected": 3*S, "actual": None}, mismatches)

    def test_selection_conflict_is_reported(self):
        def both_selected(t):
            for r in t["episodes"]:
                if r["episode_id"] == "n2":
                    r["selected"], r["displaced_by"] = True, None

        vd = write_version(self.tmp, both_selected)
        code, report = self.check(vd)
        inv = report["facts_invariants"]
        self.assertEqual(code, 1)
        self.assertFalse(inv["selected_conflicts"]["pass"])
        self.assertEqual({inv["selected_conflicts"]["violations"][0]["a"], inv["selected_conflicts"]["violations"][0]["b"]},
                         {"n1", "n2"})

    def test_displaced_by_must_be_a_conflicting_selected_episode(self):
        def wrong(t):
            for r in t["episodes"]:
                if r["episode_id"] == "n2":
                    r["displaced_by"] = "n3"  # selected, same event and kind, but no shared leg

        vd = write_version(self.tmp, wrong)
        code, report = self.check(vd)
        self.assertEqual(code, 1)
        self.assertFalse(report["facts_invariants"]["displaced_by"]["pass"])

    def test_formatter_median_and_percentile(self):
        F = Fraction
        self.assertEqual([checker.fmt(F(v)) for v in (F(0), F(5), F(-3), F(1, 2), F(-1, 8), F(7, 1200), F(10, 4),
                                                      F(1, 3), F(-2, 3), F(100))],
                         ["0", "5", "-3", "0.5", "-0.125", "7/1200", "2.5", "1/3", "-2/3", "100"])
        self.assertEqual(checker.fmt(F("0.0100")), "0.01")
        self.assertEqual(checker.median([F(1), F(4), F(2), F(3)]), F(5, 2))
        self.assertEqual(checker.median([F(3), F(1), F(2)]), F(2))
        self.assertIsNone(checker.median([]))
        self.assertEqual(checker.percentile([F(v) for v in range(1, 11)], "0.9"), F(9))
        self.assertEqual(checker.percentile([F(1), F(2)], "0.9"), F(2))
        self.assertEqual(checker.union_intervals([(0, 10), (5, 20), (30, 31), (31, 32)]), [[0, 20], [30, 32]])


if __name__ == "__main__":
    unittest.main()
