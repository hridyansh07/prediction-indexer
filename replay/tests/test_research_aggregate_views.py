"""Aggregate views on a hand-made three-event fact set; every expected value is worked out by hand."""

import tempfile
import unittest
from fractions import Fraction
from pathlib import Path

from replay.research import jsonio
from replay.research.aggregate import facts, views

H = 3_600_000_000_000
S = 1_000_000_000
CONFIG = {"aggregates_version": 2, "decided": {"high": "0.97", "low": "0.03", "deciding_window_ms": 600000},
          "lenses": ["cross", "cover_cross", "cover_same", "multi", "complement"],
          "reference_probe": {"sizing": "edge", "confirm_ms": 500, "arrival_ms": 500, "sequencing": "simultaneous"},
          "duration_thresholds_ms": [1000, 10000, 60000], "top_pairs_per_class": 20,
          "percentiles": ["0.75", "0.9", "0.99"]}
CORE = {"config": CONFIG, "config_sha256": "cfg", "facts": {}, "fragments": [],
        "inputs": [{"key_prefix": "k1", "corpus_key": "ck1", "bundles": ["b1", "b2"]},
                   {"key_prefix": "k0", "corpus_key": "ck0", "bundles": ["b3"]}],
        "superseded": [{"key": "old1", "state": "failed"}, {"key": "old2"}]}


def rows(name, *items):
    return facts.table([{field: item.get(field) for field in facts.SCHEMAS[name].names} for item in items], name)


def stat(name, exact):
    return {name + "_exact": exact, name: None if exact is None else float(Fraction(exact))}


def merged(*parts):
    out = {}
    for part in parts:
        out.update(part)
    return out


def event(bundle, state, date, week, title, game="lol"):
    return {"bundle_id": bundle, "event_id": bundle, "state": state, "context_state": "ok", "game": game, "title": title,
            "event_date": date, "event_week": week, "period_basis": "scheduled_start", "venues": [], "participants": []}


def episode(bundle, lens, eid, kind, start, end, market_set, types, pair, selected, **extra):
    base = {"bundle_id": bundle, "lens": lens, "episode_id": eid, "kind": kind, "start_ns": start * S, "end_ns": end * S,
            "duration_ns": (end - start) * S, "censored": False, "market_set": market_set, "market_types": types,
            "venue_pair": pair, "selected": selected, "settlement_review": False,
            "pairing_class": "mixed", "phase": "in_play",
            "event_date": "2026-01-05" if bundle == "b1" else "2026-01-06", "event_week": "2026-W02"}
    return merged(base, extra)


KP = "kalshi+polymarket"
MW = "map_winner+series_moneyline"
EPISODES = [
    # set A (b1): two overlapping gross episodes (union 0-200 s) plus a censored one (1000-1010 s)
    episode("b1", "cross", "g1", "gross", 0, 100, "m1,m2", MW, KP, True, gap_gross_max_exact="0.04"),
    episode("b1", "cover_cross", "g2", "gross", 50, 200, "m1,m2", MW, KP, False, gap_gross_max_exact="0.10"),
    episode("b1", "cross", "g3", "gross", 1000, 1010, "m1,m2", MW, KP, True, censored=True),
    episode("b1", "cross", "n1", "net", 10, 60, "m1,m2", MW, KP, True, net_exact="2", edge_per_set_exact="0.02",
            ref_executed_exact="1.5", ref_status="filled"),
    # unselected: in the time union, out of money
    episode("b1", "complement", "n2", "net", 20, 40, "m1,m2", MW, KP, False, net_exact="9", edge_per_set_exact="0.09",
            ref_executed_exact="9", ref_status="filled"),
    # ref_executed unknown and a settlement review
    episode("b1", "cross", "n3", "net", 2000, 2030, "m1,m2", MW, KP, True, net_exact="0.5", edge_per_set_exact="0.03",
            settlement_review=True, ref_status="censored"),
    # set B (b1), one venue
    episode("b1", "complement", "h1", "gross", 0, 360, "m2,m3", "series_moneyline", "polymarket", True,
            gap_gross_max_exact="0.2"),
    episode("b1", "complement", "k1", "net", 0, 180, "m2,m3", "series_moneyline", "polymarket", True, net_exact="1",
            edge_per_set_exact="0.05", ref_executed_exact="0", ref_status="not_confirmed"),
    # set D (b2)
    episode("b2", "cross", "q1", "gross", 0, 60, "m4,m6", MW, KP, True, gap_gross_max_exact="0.5"),
    episode("b2", "cross", "r1", "net", 0, 30, "m4,m6", MW, KP, True, net_exact="3", edge_per_set_exact="0.07",
            ref_executed_exact="2", ref_status="partial"),
    # a failed event contributes to coverage only
    episode("b3", "cross", "x1", "gross", 0, 10, "m9,m10", "series_moneyline", KP, True, gap_gross_max_exact="9"),
]


def market_set(bundle, name, types, pair, relations, joint, state="ok", count=2):
    return {"bundle_id": bundle, "market_set": name, "market_count": count, "market_types": types, "venue_pair": pair,
            "relations": relations, "joint_usable_ns": joint, "joint_state": state}


def market(bundle, mid, venue, mtype, hours_ns):
    return {"bundle_id": bundle, "market_id": mid, "venue": venue, "market_type": mtype, "two_sided_ns": hours_ns,
            "availability_state": "ok"}


TABLES = {
    "events": rows("events", event("b1", "ok", "2026-01-05", "2026-W02", "T1"),
                   event("b2", "ok", "2026-01-06", "2026-W02", "T2"),
                   merged(event("b3", "extract_failed", None, None, "T3", game=None), {"context_state": "missing",
                                                                                          "period_basis": "capture_start"})),
    "event_lenses": rows("event_lenses", {"bundle_id": "b1", "lens": "cross", "state": "ok"},
                         {"bundle_id": "b1", "lens": "multi", "state": "failed"},
                         {"bundle_id": "b2", "lens": "cross", "state": "ok"}),
    "books": rows("books", {"bundle_id": "b1", "book": 0, "profile_state": "ok"},
                  {"bundle_id": "b1", "book": 1, "profile_state": "ok"},
                  {"bundle_id": "b2", "book": 0, "profile_state": "missing"}),
    "markets": rows("markets", market("b1", "m1", "kalshi", "map_winner", H),
                    market("b1", "m2", "polymarket", "series_moneyline", 2 * H),
                    market("b1", "m3", "polymarket", "series_moneyline", H),
                    market("b2", "m4", "kalshi", "map_winner", H), market("b2", "m5", "polymarket", "map_winner", H // 2),
                    market("b2", "m6", "polymarket", "series_moneyline", H),
                    merged(market("b3", "m9", "kalshi", "series_moneyline", H), {"availability_state": "missing"})),
    "relations": rows("relations", {"bundle_id": "b1", "state": "ok"}, {"bundle_id": "b1", "state": "ok"},
                      {"bundle_id": "b2", "state": "conflict"}),
    "episodes": rows("episodes", *EPISODES),
    "episode_legs": rows("episode_legs"),
    "probes": rows("probes"),
    "market_sets": rows("market_sets",
                        market_set("b1", "m1,m2", MW, KP, ["MUTUAL_EXCLUSION"], 7200 * S),
                        market_set("b1", "m2,m3", "series_moneyline", "polymarket", ["IDENTITY"], 3600 * S),
                        market_set("b1", "m1,m3", MW, KP, ["MUTUAL_EXCLUSION"], None, "missing"),
                        market_set("b2", "m4,m6", MW, KP, ["IDENTITY"], 240 * S),
                        market_set("b3", "m9,m10", "series_moneyline", KP, [], 100 * S)),
}


def write_facts(directory):
    (Path(directory) / "facts").mkdir()
    for name, table in TABLES.items():
        (Path(directory) / "facts" / f"{name}.parquet").write_bytes(facts.parquet_bytes(table))


class ViewsTest(unittest.TestCase):
    maxDiff = None

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        write_facts(cls.tmp.name)
        cls.out = views.build_views(Path(cls.tmp.name), CORE)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_documents(self):
        self.assertEqual(sorted(self.out), ["coverage", "disagreement_duration_by_venue_pair", "edge_by_period", "edge_by_phase",
                                            "sibling_disagreement", "sibling_pairs"])
        for name, document in self.out.items():
            self.assertEqual((document["view"], document["view_version"], document["config_sha256"]),
                             (name, 2, "cfg"))
            self.assertEqual(document["population"], {
                "inputs": [{"key_prefix": "k0", "corpus_key": "ck0", "bundles": 1},
                           {"key_prefix": "k1", "corpus_key": "ck1", "bundles": 2}],
                "events_by_state": [{"state": "extract_failed", "count": 1}, {"state": "ok", "count": 2}],
                "event_date_range": {"first": "2026-01-05", "last": "2026-01-06"},
                "statement": views.STATEMENT})
            self.assertTrue(document["notes"])
        self.assertEqual(self.out["coverage"]["rows"], [])

    def test_edge_by_phase(self):
        self.assertEqual(self.out["edge_by_phase"]["rows"], [
            merged({"lens": "complement", "pairing_class": "mixed", "phase": "in_play", "episodes": 1,
                    "settlement_review_episodes": 0}, stat("net_sum", "1"), stat("settlement_review_net_sum", "0"),
                   stat("ref_executed_sum", "0"), stat("median_edge_per_set", "0.05"), stat("median_duration_ms", "180000")),
            merged({"lens": "cross", "pairing_class": "mixed", "phase": "in_play", "episodes": 3,
                    "settlement_review_episodes": 1}, stat("net_sum", "5"), stat("settlement_review_net_sum", "0.5"),
                   stat("ref_executed_sum", "3.5"), stat("median_edge_per_set", "0.03"), stat("median_duration_ms", "30000")),
        ])

    def test_phase_cells_keep_pairing_class_and_phase_distinct(self):
        episodes = [{**e, **({"pairing_class": "map_winner"} if e["episode_id"] == "r1" else {}),
                     **({"phase": "post_match"} if e["episode_id"] == "n3" else {})} for e in EPISODES]
        with tempfile.TemporaryDirectory() as tmp:
            write_facts(tmp)
            (Path(tmp) / "facts/episodes.parquet").write_bytes(facts.parquet_bytes(rows("episodes", *episodes)))
            cells = views.build_views(Path(tmp), CORE)["edge_by_phase"]["rows"]
        self.assertEqual([(r["lens"], r["pairing_class"], r["phase"], r["net_sum_exact"],
                           r["settlement_review_net_sum_exact"]) for r in cells], [
            ("complement", "mixed", "in_play", "1", "0"),
            ("cross", "map_winner", "in_play", "3", "0"),
            ("cross", "mixed", "in_play", "2", "0"),
            ("cross", "mixed", "post_match", "0", "0.5")])

    def test_edge_by_period(self):
        def cell(kind, period, types, events, hours, nets, **kw):
            zero = {"net_selected": 0, "net_unselected": 0, "gross_selected": 0, "gross_unselected": 0,
                    "executed_unknown": 0, "settlement_review_net": 0}
            return merged(zero, {"period_kind": kind, "period": period, "market_types": types, "events": events},
                          stat("market_hours", hours), *(stat(k, v) for k, v in nets.items()), kw)

        def stats(med, p90, net_sum, per_hour, executed, executed_per_hour, dis, review_sum="0"):
            return {"settlement_review_net_sum": review_sum, "edge_per_set_median": med, "edge_per_set_p90": p90, "net_sum": net_sum,
                    "net_per_market_hour": per_hour, "executed_sum": executed,
                    "executed_per_market_hour": executed_per_hour, "disagreement_h": dis}

        expected = [
            cell("day", "2026-01-05", MW, 1, "4", stats("0.02", "0.02", "2", "0.5", "1.5", "0.375", "7/120", "0.5"),
                 net_selected=1, net_unselected=1, gross_selected=2, gross_unselected=1, executed_unknown=0,
                 settlement_review_net=1),
            cell("day", "2026-01-05", "series_moneyline", 1, "3",
                 stats("0.05", "0.05", "1", "1/3", "0", "0", "0.1"), net_selected=1, gross_selected=1),
            cell("day", "2026-01-06", MW, 1, "2.5", stats("0.07", "0.07", "3", "1.2", "2", "0.8", "1/60"),
                 net_selected=1, gross_selected=1),
            cell("day", "2026-01-06", "series_moneyline", 1, "1", stats(None, None, "0", "0", "0", "0", "0")),
            cell("week", "2026-W02", MW, 2, "6.5", stats("0.045", "0.07", "5", "10/13", "3.5", "7/13", "0.075", "0.5"),
                 net_selected=2, net_unselected=1, gross_selected=3, gross_unselected=1, executed_unknown=0,
                 settlement_review_net=1),
            cell("week", "2026-W02", "series_moneyline", 2, "4",
                 stats("0.05", "0.05", "1", "0.25", "0", "0", "0.1"), net_selected=1, gross_selected=1),
        ]
        self.assertEqual(self.out["edge_by_period"]["rows"], expected)
        # the flagged selected net episode (0.5) is in settlement_review_net_sum, not net_sum
        day = self.out["edge_by_period"]["rows"][0]
        self.assertEqual((day["settlement_review_net_sum_exact"], day["net_sum_exact"]), ("0.5", "2"))

    def test_sibling_disagreement(self):
        def top(bundle, title, date, name, share, seconds, net):
            return merged({"bundle_id": bundle, "title": title, "event_date": date, "market_set": name},
                          stat("disagreement_share", share), stat("disagreement_s", seconds), stat("net_sum", net))

        poly = merged(
            {"game": "lol", "market_types": "series_moneyline", "venue_pair": "polymarket", "pairs": 1, "events": 1,
             "net_selected": 1, "net_unselected": 0, "gross_selected": 1, "gross_unselected": 0,
             "executed_unknown": 0, "settlement_review_net": 0, "relations": ["IDENTITY"],
             "top_pairs": [top("b1", "T1", "2026-01-05", "m2,m3", "0.1", "360", "1")]},
            stat("joint_usable_h", "1"), stat("disagreement_h", "0.1"), stat("disagreement_share", "0.1"),
            stat("pair_share_median", "0.1"), stat("pair_share_p90", "0.1"), stat("gross_duration_median_s", "360"),
            stat("gap_gross_median", "0.2"), stat("edge_h", "0.05"), stat("net_sum", "1"),
            stat("edge_per_set_median", "0.05"), stat("executed_sum", "0"), stat("settlement_review_net_sum", "0"))
        mixed = merged(
            {"game": "lol", "market_types": MW, "venue_pair": KP, "pairs": 3, "events": 2, "net_selected": 2,
             "net_unselected": 1, "gross_selected": 3, "gross_unselected": 1, "executed_unknown": 0,
             "settlement_review_net": 1, "relations": ["IDENTITY", "MUTUAL_EXCLUSION"],
             "top_pairs": [top("b2", "T2", "2026-01-06", "m4,m6", "0.25", "60", "3"),
                           top("b1", "T1", "2026-01-05", "m1,m2", "7/240", "210", "2")]},
            stat("joint_usable_h", "31/15"), stat("disagreement_h", "0.075"), stat("disagreement_share", "9/248"),
            stat("pair_share_median", "67/480"), stat("pair_share_p90", "0.25"),
            stat("gross_duration_median_s", "60"), stat("gap_gross_median", "0.1"), stat("edge_h", "11/360"),
            stat("net_sum", "5"), stat("edge_per_set_median", "0.045"), stat("executed_sum", "3.5"),
            stat("settlement_review_net_sum", "0.5"))
        self.assertEqual(self.out["sibling_disagreement"]["rows"], [poly, mixed])
        self.assertEqual((mixed["settlement_review_net_sum_exact"], mixed["net_sum_exact"]), ("0.5", "5"))

    def test_sibling_pairs(self):
        pairs = self.out["sibling_pairs"]["rows"]
        self.assertEqual([(p["bundle_id"], p["market_set"]) for p in pairs],
                         [("b2", "m4,m6"), ("b1", "m2,m3"), ("b1", "m1,m2"), ("b1", "m1,m3")])
        a = pairs[2]
        self.assertEqual(a["lenses"], ["complement", "cover_cross", "cross"])
        self.assertEqual((a["gross_episodes"], a["gross_selected"], a["net_episodes"], a["net_selected"]), (3, 2, 3, 1))
        for name, exact in (("joint_usable_s", "7200"), ("disagreement_s", "210"), ("disagreement_share", "7/240"),
                            ("longest_gross_s", "150"), ("gap_gross_max", "0.1"), ("gap_gross_median", "0.07"),
                            ("edge_s", "80"), ("net_sum", "2"), ("edge_per_set_median", "0.02"),
                            ("executed_sum", "1.5"), ("settlement_review_net_sum", "0.5")):
            self.assertEqual((a[name + "_exact"], a[name]), (exact, float(Fraction(exact))), name)
        self.assertEqual((a["executed_unknown"], a["settlement_review_net"]), (0, 1))
        self.assertNotEqual(a["net_sum_exact"], "2.5")  # the flagged 0.5 is not in net_sum
        empty = pairs[3]  # joint_state missing, no episodes
        self.assertEqual((empty["disagreement_share_exact"], empty["joint_usable_s_exact"], empty["lenses"],
                          empty["net_sum_exact"], empty["disagreement_s_exact"]), (None, None, [], "0", "0"))
        self.assertEqual(empty["settlement_review_net_sum_exact"], "0")

    def test_duration(self):
        by = {(r["venue_pair"], r["lens"], r["kind"]): r for r in self.out["disagreement_duration_by_venue_pair"]["rows"]}
        self.assertEqual(list(by)[:2], [(KP, "all", "gross"), (KP, "cross", "gross")])
        pooled = by[(KP, "all", "gross")]
        self.assertEqual(pooled["episodes"], 3)  # the unselected g2 is out
        self.assertEqual((pooled["duration_median_s_exact"], pooled["duration_p75_s_exact"],
                          pooled["duration_p90_s_exact"], pooled["duration_max_s_exact"]), ("60", "100", "100", "100"))
        self.assertEqual([s["share_exact"] for s in pooled["share_ge"]], ["1", "1", "2/3"])
        self.assertEqual([s["threshold_ms"] for s in pooled["share_ge"]], [1000, 10000, 60000])
        self.assertEqual((pooled["censored_share_exact"], pooled["pair_hours_exact"], pooled["pair_hours_unknown"]),
                         ("1/3", "31/15", 0))
        net = by[(KP, "all", "net")]
        self.assertEqual((net["episodes"], net["duration_median_s_exact"]), (3, "30"))
        self.assertNotIn((KP, "complement", "net"), by)  # its only episode is unselected

    def test_coverage(self):
        c = self.out["coverage"]["coverage"]
        self.assertEqual(c["events_by_state"], [{"state": "extract_failed", "count": 1}, {"state": "ok", "count": 2}])
        self.assertEqual(c["market_sets_by_joint_state"], [{"joint_state": "missing", "count": 1},
                                                           {"joint_state": "ok", "count": 4}])
        self.assertEqual(c["episodes_by_kind_selection"], [{"kind": "gross", "selected": 5, "unselected": 1},
                                                           {"kind": "net", "selected": 4, "unselected": 1}])
        self.assertEqual(c["episodes_by_kind_ref_status"], [
            {"kind": "gross", "ref_status": None, "count": 6}, {"kind": "net", "ref_status": "censored", "count": 1},
            {"kind": "net", "ref_status": "filled", "count": 2}, {"kind": "net", "ref_status": "not_confirmed", "count": 1},
            {"kind": "net", "ref_status": "partial", "count": 1}])
        self.assertEqual(c["superseded_by_state"], [{"state": "failed", "count": 1}, {"state": "superseded", "count": 1}])
        self.assertEqual(c["relations_by_state"], [{"state": "conflict", "count": 1}, {"state": "ok", "count": 2}])
        self.assertEqual(c["books_by_profile_state"], [{"profile_state": "missing", "count": 1},
                                                       {"profile_state": "ok", "count": 2}])

    def test_deterministic_bytes(self):
        again = views.build_views(Path(self.tmp.name), CORE)
        for name in self.out:
            self.assertEqual(jsonio.dumps(self.out[name]), jsonio.dumps(again[name]))

    def test_median_and_percentile(self):
        self.assertEqual(views.median([1, 2, 9]), Fraction(2))
        self.assertEqual(views.median([1, 2, 4, 9]), Fraction(3))
        self.assertEqual(views.median([Fraction(1, 3), Fraction(2, 3)]), Fraction(1, 2))
        self.assertIsNone(views.median([]))
        ordered = list(range(1, 11))
        self.assertEqual([views.nearest_rank(ordered, p) for p in ("0.1", "0.75", "0.9", "0.99", "1")],
                         [1, 8, 9, 10, 10])
        self.assertEqual(views.nearest_rank([5], "0.01"), 5)
        self.assertIsNone(views.nearest_rank([], "0.5"))


if __name__ == "__main__":
    unittest.main()
