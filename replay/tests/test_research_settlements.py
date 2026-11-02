"""Offline settlement contracts, exclusions, additive facts and unchanged legacy identity."""
import hashlib
import json
import tempfile
import unittest
from fractions import Fraction
from pathlib import Path

import pyarrow.parquet as pq

from replay.research.aggregate import pipeline, settlements
from replay.research.jsonio import ResearchError
from replay.tests.test_research_aggregate_extract import CONFIG, AGG, OK, prepare, with_relationships, corpus_result


def pull(root, *, kalshi=None, poly=None):
    root.mkdir()
    (root / "limitless-slugs.json").write_text('{}')
    bodies = [ ("kalshi.json", "https://api.elections.kalshi.com/trade-api/v2/markets?tickers=X", {"markets": kalshi or []}),
               ("polymarket.json", "https://gamma-api.polymarket.com/markets", poly or []),
               ("limitless.json", "https://api.limitless.exchange/markets/slug",
                {"id": 12, "status": "RESOLVED", "winningOutcomeIndex": 1})]
    entries = []
    for name, url, body in bodies:
        data = json.dumps(body).encode()
        (root / name).write_bytes(data)
        entries.append({"path": name, "url": url, "status": 200, "fetched_at_ns": 1,
                        "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)})
    (root / "manifest.ndjson").write_text(''.join(json.dumps(e) + '\n' for e in entries))
    return root


def k(ticker, value, result, status="finalized"):
    return {"ticker": ticker, "status": status, "result": result, "settlement_value_dollars": value,
            "close_time": "2026-01-01T00:00:00.123456Z", "settlement_ts": "2026-01-01T00:01:00Z"}


def p(mid, prices, resolved=True):
    return {"id": mid, "closed": resolved, "umaResolutionStatus": "resolved" if resolved else "proposed",
            "clobTokenIds": json.dumps([f"{mid}a", f"{mid}b"]), "outcomePrices": json.dumps(prices),
            "closedTime": "2026-01-01 00:02:00+00"}


class SettlementTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()

    def test_normalization_and_payouts(self):
        directory = pull(self.root / "pull", kalshi=[k("Y", "1", "yes"), k("N", "0", "no"),
            k("V", "0.4", "scalar"), k("F", "0.7", "", "settled"), k("U", None, "", "active")],
            poly=[p("1", ["1", "0"]), p("2", ["0.5", "0.5"]), p("3", ["0.9", "0.1"], False)])
        m, paid, identity = settlements.load(directory)
        self.assertEqual([m["kalshi:"+x]["state"] for x in "YNVFU"], ["normal", "normal", "void", "void", "unsettled"])
        self.assertEqual([m["polymarket:"+x]["state"] for x in "123"], ["normal", "void", "unsettled"])
        self.assertEqual(m["kalshi:Y"]["close_ns"], 1767225600123456000)
        self.assertNotIn("close_ns", m["polymarket:1"])
        self.assertEqual(m["limitless:12"]["state"], "normal")
        self.assertEqual(identity["file_count"], 3)
        self.assertEqual(identity["sidecar_sha256"], hashlib.sha256(b'{}').hexdigest())
        self.assertEqual(settlements.leg_payout(dict(instrument="kalshi:V", venue="kalshi", negated=True), paid), Fraction(3,5))
        self.assertIsNone(settlements.leg_payout(dict(instrument="polymarket:3a", venue="polymarket", negated=False), paid))

    def test_tampering_and_sidecar(self):
        for mutation in ("hash", "extra", "missing", "duplicate", "sidecar_missing", "sidecar_shape", "sidecar_order"):
            with self.subTest(mutation=mutation):
                directory = pull(self.root / mutation)
                if mutation == "hash":
                    (directory / "kalshi.json").write_text('{}')
                elif mutation == "extra":
                    (directory / "extra.json").write_text('{}')
                elif mutation == "missing":
                    (directory / "kalshi.json").unlink()
                elif mutation == "duplicate":
                    file = directory / "manifest.ndjson"
                    file.write_text(file.read_text() * 2)
                elif mutation == "sidecar_missing":
                    (directory / "limitless-slugs.json").unlink()
                else:
                    (directory / "limitless-slugs.json").write_text('[]' if mutation == "sidecar_shape" else '{"1":["z","a"]}')
                with self.assertRaises(ResearchError):
                    settlements.load(directory)

    def test_exclusion_precedence_and_official_end(self):
        def market(state, venue="kalshi", kind="series_moneyline", close=20):
            return dict(state=state, venue=venue, market_type=kind, close_ns=close)
        for markets, void_leg, state, reason in [
            ([market("void")], True, "void", "series_voided"),
            ([market("void"), market("normal", "polymarket", close=1)], True, "venues_disagree", "venues_disagree"),
            ([market("normal")], True, "normal", "edge_on_voided_market"),
            ([market("normal"), market("unsettled", "polymarket")], False, "unsettled", None),
            ([], False, "no_series_market", None),
        ]:
            row = settlements.event_row("b", markets, void_leg)
            self.assertEqual((row["series_settlement"], row["exclusion_reason"]), (state, reason))
            self.assertEqual(row["excluded"], reason is not None)
            self.assertEqual(row["official_end_ns"], 20 if markets else None)

    def test_actual_net_above_one_unknown_and_void(self):
        ep = dict(bundle_id="b", lens="cover_cross", episode_id="e", start_ns=20, net_exact="2", quantity_exact="7")
        legs = [dict(market_id="kalshi:X", instrument="kalshi:X", venue="kalshi", negated=True),
                dict(market_id="polymarket:1", instrument="polymarket:1a", venue="polymarket", negated=False)]
        paid = {"kalshi:X": Fraction(0), "polymarket:1a": Fraction(1)}
        row = settlements.episode_row(ep, legs, {}, paid, 20)
        self.assertEqual((row["payout_exact"], row["actual_net_exact"], row["after_official_end"]), ("2", "9", True))
        row = settlements.episode_row(ep, legs, {"kalshi:X": {"state": "void"}}, {"kalshi:X": Fraction(2,5)}, None)
        self.assertEqual(row["settlement_state"], "void")
        self.assertIsNone(row["payout_exact"])
        self.assertIsNone(row["after_official_end"])

    def test_pipeline_identity_missing_market_and_new_view(self):
        key = self.root / "aaaaaaaaaaaaaaaa"
        key.mkdir()
        corpus_result(key, OK, before_commit=prepare, context_edit=with_relationships())
        out = self.root / "out"
        args = ([key], out, CONFIG, AGG)
        kwargs = dict(results_root=self.root, log=lambda _: None)
        version = pipeline.aggregate(*args, **kwargs)[0]
        self.assertEqual(version, "a5e61db471e6b5b1")  # d8f42a5 gave 60701376e1c4812a; EXTRACT_VERSION 3 changes only the fragment identity here
        directory = pull(self.root / "pull")
        new = pipeline.aggregate(*args, **kwargs, settlements=directory)[0]
        root = out / new
        rows = pq.read_table(root / "facts/settlements.parquet").to_pylist()
        self.assertTrue(all(r["state"] == "missing" for r in rows))
        doc = json.loads((root / "views/edge_by_settlement.json").read_text())
        self.assertEqual(doc["view_version"], 3)
        self.assertEqual(sum(r["episodes"] for r in doc["rows"]), 2)
        self.assertTrue(all(r["actual_net_sum_exact"] == "0" for r in doc["rows"]))
        from scripts import research_aggregate_check as checker
        self.assertEqual(checker.main([str(root), "--settlements", str(directory)]), 0,
                         (root / "check.json").read_text())
        self.assertEqual(pipeline.aggregate(*args, **kwargs)[0], version)

    def test_pull_pure_helpers(self):
        from scripts import research_settlements_pull as script
        from urllib.parse import urlsplit, parse_qs
        self.assertEqual(list(script.chunks(list(range(5)), 2)), [[0, 1], [2, 3], [4]])
        self.assertEqual(list(script.chunks([])), [])
        self.assertEqual(parse_qs(urlsplit(script.kalshi_url(["A", "B"])).query),
                         {"tickers": ["A,B"], "limit": ["1000"]})
        self.assertEqual(parse_qs(urlsplit(script.polymarket_url(["1", "2"], "true")).query),
                         {"id": ["1", "2"], "closed": ["true"], "limit": ["500"]})
        self.assertTrue(script.market_url(script.LIMITLESS, "a/b c").endswith("/markets/a%2Fb%20c"))

    def test_written_facts_exclude_void_legs_even_unselected_gross_and_price_covers(self):
        from replay.research.aggregate import facts, views
        from replay.tests.test_research_aggregate_views import rows, event, episode, market, market_set, CORE
        from scripts import research_aggregate_check as checker
        directory = pull(self.root / "pull", kalshi=[k("Y", "1", "yes"), k("V", "0.4", "scalar")],
                         poly=[p("1", ["1", "0"]), p("2", ["0.9", "0.1"], False)])
        root = self.root / "version"
        (root / "facts").mkdir(parents=True)
        data = {name: rows(name) for name in facts.TABLES}
        data["events"] = rows("events", *(event(b, "ok", "2026-01-01", "2026-W01", b) for b in ("b1", "b2", "b3")))
        data["markets"] = rows("markets", market("b1", "kalshi:Y", "kalshi", "series_moneyline", 1),
            market("b1", "polymarket:1", "polymarket", "map_winner", 1),
            market("b2", "kalshi:V", "kalshi", "map_winner", 1),
            market("b3", "kalshi:V", "kalshi", "series_moneyline", 1))
        close = settlements.iso_ns("2026-01-01T00:00:00.123456Z")
        eps, legs = [], []
        for i, (phase, start, review, mid) in enumerate([
            ("in_play", close + 1, False, "1"),  # still before_decided, even after official end
            ("post_match", close - 1, True, "1"),
            ("after_leg_decided", close, False, "1"),
            ("post_match", close + 1, False, "2"),
        ]):
            e = episode("b1", "cross", str(i), "net", 0, 1, "kalshi:Y,polymarket:1", "series_moneyline", "kalshi+polymarket", True,
                        net_exact="2", quantity_exact="7", ref_executed_exact="1", edge_per_set_exact="0.2",
                        start_ns=start, end_ns=start+1000, phase=phase, settlement_review=review)
            eps.append(e)
            for instrument, market_id, venue in [("kalshi:Y", "kalshi:Y", "kalshi"),
                                                 (f"polymarket:{mid}a", f"polymarket:{mid}", "polymarket")]:
                legs.append(dict(bundle_id="b1", lens="cross", episode_id=str(i), instrument=instrument,
                                 market_id=market_id, venue=venue, negated=False))
        for b in ("b2", "b3"):
            eps.append(episode(b, "cross", b, "gross", 0, 1, "kalshi:V", "map_winner", "kalshi", False))
            legs.append(dict(bundle_id=b, lens="cross", episode_id=b, instrument="kalshi:V", market_id="kalshi:V",
                             venue="kalshi", negated=False))
        data["episodes"], data["episode_legs"] = rows("episodes", *eps), rows("episode_legs", *legs)
        data["market_sets"] = rows("market_sets", market_set("b1", "kalshi:Y,polymarket:1", "series_moneyline", "kalshi+polymarket", [], 1000))
        for name, table in data.items():
            (root / "facts" / f"{name}.parquet").write_bytes(facts.parquet_bytes(table))
        normalized = settlements.load(directory)
        extra = settlements.write_facts(root, normalized)
        core = dict(CORE, facts=extra, inputs={"corpus": CORE["inputs"], "settlements": normalized[2]})
        result = views.build_views(root, core)
        coverage = result["coverage"]["coverage"]
        self.assertEqual(coverage["excluded_events"]["counts_by_reason"],
                         [{"reason": "edge_on_voided_market", "count": 1}, {"reason": "series_voided", "count": 1}])
        self.assertEqual(coverage["events_by_state"], [{"state": "ok", "count": 1}])
        rows_by_late = {r["late"]: r for r in result["edge_by_settlement"]["rows"]}
        self.assertEqual(set(rows_by_late), {"before_decided", "late_open", "after_official_end"})
        self.assertEqual(result["edge_by_settlement"]["totals"]["actual_net_sum_exact"], "27") # three (2 + 7)
        self.assertEqual(sum(r["unsettled_episodes"] for r in result["edge_by_settlement"]["rows"]), 1)
        derived, report = checker.settlement_check(root, core, directory)
        self.assertTrue(report["pass"], report)
        independent, cov = checker.build_views(checker.load_data(root, {**core, "facts": {
            **{n: {"path": f"facts/{n}.parquet"} for n in facts.TABLES}, **extra}}, derived), core, root.name)
        self.assertEqual(independent["edge_by_settlement"], result["edge_by_settlement"]["rows"])
        self.assertEqual(cov["excluded_events"], coverage["excluded_events"])

        # An entirely excluded corpus still has valid empty views and checker agreement.
        void_pull = pull(self.root / "all-void", kalshi=[k("Y", "0.5", "scalar"), k("V", "0.4", "scalar")])
        empty = self.root / "empty-version"
        (empty / "facts").mkdir(parents=True)
        for name, table in data.items():
            (empty / "facts" / f"{name}.parquet").write_bytes(facts.parquet_bytes(table))
        normalized = settlements.load(void_pull)
        extra = settlements.write_facts(empty, normalized)
        core = dict(CORE, facts={**{n: {"path": f"facts/{n}.parquet"} for n in facts.TABLES}, **extra},
                    inputs={"corpus": CORE["inputs"], "settlements": normalized[2]})
        result = views.build_views(empty, core)
        derived, report = checker.settlement_check(empty, core, void_pull)
        independent, cov = checker.build_views(checker.load_data(empty, core, derived), core, empty.name)
        self.assertTrue(report["pass"], report)
        self.assertEqual(result["edge_by_settlement"]["rows"], [])
        self.assertEqual(cov, result["coverage"]["coverage"])


if __name__ == "__main__":
    unittest.main()
