"""The Targeter bundle index reproduces Universe's bodies from the run archive alone.

docs/specs/TARGETER_BUNDLE_INDEX_V1.md §6. The same hand-made archive is
ingested into a real Universe store and built into an index; every body replay
reads must be equal.
"""

import json
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

from archive.storage import INDEPENDENT, LocalObjectStore
from replay.targeter_index import IndexedUniverse, TargeterIndex, TargeterIndexError, build_index
from tests.test_event_universe_store import (
    G1,
    G2,
    G3,
    G4,
    R1,
    R2,
    R3,
    R4,
    _publish_run,
    _retained_report,
    _retirement_report,
    _selection_report,
)
from tests.test_targeter_v2_us_sports import LeagueTestCase
from tests import test_universe_league_claims as league_claims
from universe.ingest.sync import UniverseSync
from universe.store import UniverseStore


JOB = "20260101T050000Z-0123456789abcdef"


class _Archive:
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.objects = LocalObjectStore(
            self.root / "objects", store_id="archive", durability=INDEPENDENT
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def build(self, name: str = "index"):
        return build_index(
            self.objects, self.root / name, code_revision="test",
            temp_root=self.root / "tmp",
        )


class TargeterIndexEquivalenceTests(_Archive, unittest.TestCase):
    def publish_history(self):
        origin = _publish_run(self.objects, _selection_report(R1, G1))
        _publish_run(self.objects, _retained_report(R2, G2, origin))
        _publish_run(self.objects, _selection_report(R3, G3))
        _publish_run(self.objects, _retirement_report(R4, G4, origin))

    def test_every_body_equals_the_universe_api(self):
        self.publish_history()
        database = UniverseStore(self.root / "universe.sqlite3")
        database.initialize()
        result = UniverseSync(database, self.objects).sync_range(
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
        self.assertEqual(result.failure_count, 0, result.as_record())

        index = self.build()
        self.assertEqual(index["failures"], [])
        reader = TargeterIndex(self.root / "index")

        expected_history, more = database.list_selections(bundle_id="bundle-1", sort="selected")
        self.assertFalse(more)
        self.assertEqual([row["run_id"] for row in expected_history], [R1, R2, R3])
        self.assertEqual(reader.history("bundle-1"), expected_history)
        for row in expected_history:
            self.assertEqual(
                reader.selection_detail(row["run_id"], "bundle-1"),
                database.selection_detail(row["run_id"], "bundle-1"),
            )
        self.assertEqual(reader.outcomes("bundle-1"), database.bundle_outcomes("bundle-1"))
        self.assertEqual(reader.retired_bundles(), ["bundle-1"])
        self.assertEqual(index["bundles"]["bundle-1"]["retired"], True)

    def test_indexed_history_resolves_like_the_universe_history_client(self):
        from replay.jobs import contracts
        from replay.jobs.stages import HistoryClient
        from replay.targeter_index import IndexedHistory
        from replay.tests.test_jobs_contracts import request as request_document

        self.publish_history()
        database = UniverseStore(self.root / "universe.sqlite3")
        database.initialize()
        UniverseSync(database, self.objects).sync_range(
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
        self.build()
        root = Path(__file__).resolve().parents[1]
        config = contracts.parse_runner_config((root / "configs/replay_runner.json").read_bytes())
        request = contracts.parse_request(
            json.dumps({**request_document(), "bundle_id": "bundle-1"}).encode(), config
        )
        selections, _more = database.list_selections(bundle_id="bundle-1", sort="selected")
        history: list = []
        retirement = HistoryClient._collect(selections, "bundle-1", history, set(), None)
        expected = HistoryClient._resolved(JOB, request, config, history, retirement)
        self.assertEqual(IndexedHistory(self.root / "index").resolve(JOB, request, config), expected)

    def test_rebuilding_unchanged_inputs_writes_no_event_file(self):
        self.publish_history()
        first = self.build()
        (entry,) = first["events"].values()
        path = self.root / "index" / entry["file"]
        before = path.stat()
        second = self.build()
        self.assertEqual(second["events"], first["events"])
        after = path.stat()
        self.assertEqual((before.st_ino, before.st_mtime_ns), (after.st_ino, after.st_mtime_ns))

    def test_a_new_run_names_a_new_event_file(self):
        _publish_run(self.objects, _selection_report(R1, G1))
        first = self.build()
        _publish_run(self.objects, _selection_report(R3, G3))
        second = self.build()
        (old,), (new,) = first["events"].values(), second["events"].values()
        self.assertNotEqual(old["input_sha256"], new["input_sha256"])
        self.assertNotEqual(old["file"], new["file"])
        self.assertTrue((self.root / "index" / old["file"]).exists())

    def test_a_tampered_event_file_is_refused(self):
        _publish_run(self.objects, _selection_report(R1, G1))
        index = self.build()
        (entry,) = index["events"].values()
        path = self.root / "index" / entry["file"]
        document = json.loads(path.read_bytes())
        document["bundles"]["bundle-1"]["history"][0]["sport"] = "tampered"
        path.write_text(json.dumps(document))
        with self.assertRaisesRegex(TargeterIndexError, "does not match index.json"):
            TargeterIndex(self.root / "index").history("bundle-1")

    def test_a_run_whose_origin_is_missing_is_listed_not_guessed(self):
        origin = _publish_run(self.objects, _selection_report(R1, G1))
        _publish_run(self.objects, _retained_report(R2, G2, origin))
        index = build_index(
            self.objects, self.root / "index", code_revision="test",
            start=datetime(2026, 1, 1, 0, 5, tzinfo=timezone.utc),
            temp_root=self.root / "tmp",
        )
        self.assertEqual([failure["run_id"] for failure in index["failures"]], [R2])
        self.assertIn("no complete origin occurrence", index["failures"][0]["reason"])
        self.assertEqual(index["bundles"], {})

    def test_indexed_universe_answers_like_universe_http(self):
        _publish_run(self.objects, _selection_report(R1, G1))
        self.build()
        source = IndexedUniverse(self.root / "index")
        detail = source({"run_id": R1}, "bundle-1")
        self.assertEqual(detail["run_id"], R1)
        self.assertEqual(detail["context"]["bundle_id"], "bundle-1")
        self.assertEqual(source.outcomes("bundle-1")["bundle_id"], "bundle-1")
        from replay.preparation import SourceUnavailable

        with self.assertRaises(SourceUnavailable):
            source.outcomes("absent")


class TargeterIndexLeagueTests(_Archive, LeagueTestCase):
    _report = league_claims.LeagueClaimProjectionTests._report
    _tie_possible_bundle = league_claims.LeagueClaimProjectionTests._tie_possible_bundle

    def setUp(self) -> None:
        LeagueTestCase.setUp(self)
        _Archive.setUp(self)

    def test_a_league_run_universe_refuses_builds_with_tie_aware_claims(self):
        bundle, polymarket_events = self._tie_possible_bundle()
        _analysis, report, events, markets = self._report(bundle, polymarket_events)
        _publish_run(self.objects, report, catalog_rows=(events, markets))

        index = self.build()
        self.assertEqual(index["failures"], [])
        outcomes = TargeterIndex(self.root / "index").outcomes(bundle.bundle_id)
        self.assertEqual(outcomes["status"], "complete")
        claims = {
            (market["market_id"], ref["claim_key"]): ref["claim_id"]
            for market in outcomes["markets"]
            for ref in market["claims"]
        }
        moneyline = claims[("kalshi:KXNBAGAME-26AUG03PORCHA-POR", "claim=0")]
        or_tie = claims[("polymarket:sp-half", "claim=1")]
        # Rebuilt without ties_possible these two would be one claim.
        self.assertNotEqual(moneyline, or_tie)

    def _ladder_grows_after_a_total_closes(self, **closed_changes):
        """Two runs: a Polymarket total closes as Kalshi lists another line.

        A points outcome key is a rank among the listed thresholds, so the new
        line changes the space shape and with it every claim ID. The closed
        market is excluded from the second run's claims, so its only recorded
        claim IDs belong to the first run's shape.
        """
        (bundle,) = self.bundle()[0]
        _analysis, report, events, markets = self._report(bundle)
        _publish_run(self.objects, report, catalog_rows=(events, markets))

        by_id = {market.target_id: market for market in bundle.markets}
        total = by_id["kalshi:KXNBATOTAL-26AUG03PORCHA-212"]
        added = replace(
            total,
            venue_market_id="KXNBATOTAL-26AUG03PORCHA-230",
            subscription_ids=("KXNBATOTAL-26AUG03PORCHA-230",),
            parameters={
                **total.parameters, "claims": [{"token": 0, "kind": "over", "line": 229.5}]
            },
        )
        closed = replace(
            by_id["polymarket:tot"], status="closed", accepting_orders=False, **closed_changes
        )
        grown = replace(
            bundle,
            markets=tuple(
                closed if market.target_id == closed.target_id else market
                for market in bundle.markets
            ) + (added,),
        )
        _analysis, report, events, markets = self._report(
            grown, run=(R2, G2), exclusions={closed.target_id: ["not_open_for_orders"]}
        )
        _publish_run(self.objects, report, catalog_rows=(events, markets))
        index = self.build()
        self.assertEqual(index["failures"], [])
        outcomes = TargeterIndex(self.root / "index").outcomes(bundle.bundle_id)
        return closed, {market["market_id"]: market for market in outcomes["markets"]}

    def test_a_closed_market_keeps_its_mask_when_the_ladder_grows(self):
        closed, markets = self._ladder_grows_after_a_total_closes()
        self.assertEqual(
            {market_id: market["mask_status"] for market_id, market in markets.items()},
            dict.fromkeys(markets, "MASKED"),
        )
        # Both venues' over 211.5 is one claim in the grown space too.
        over = {ref["claim_key"]: ref["claim_id"] for ref in markets[closed.target_id]["claims"]}
        (kalshi,) = markets["kalshi:KXNBATOTAL-26AUG03PORCHA-212"]["claims"]
        self.assertEqual(over["claim=0"], kalshi["claim_id"])

    def test_a_closed_market_whose_line_moved_is_still_a_conflict(self):
        closed, markets = self._ladder_grows_after_a_total_closes(
            parameters={
                "claims": [
                    {"token": 0, "kind": "over", "line": 229.5},
                    {"token": 1, "kind": "under", "line": 229.5},
                ]
            }
        )
        self.assertEqual(markets[closed.target_id]["mask_status"], "CLAIM_CONFLICT")
        self.assertEqual(markets[closed.target_id]["reason"], "recorded_claim_mismatch")


if __name__ == "__main__":
    unittest.main()
