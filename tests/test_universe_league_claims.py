"""Universe must rebuild a points-game league bundle exactly as the targeter built it.

Universe re-derives claims from its own projection rows and refuses a run whose
recomputed claims assert a cross-venue relation the report did not record. A
league event carries `league_family`, `participant_variants` and
`ties_possible`; if the projection drops them, the rebuilt bundle compiles a
different outcome space and every US run is refused.
"""

import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

from targeter.v2.models import isoformat
from targeter.v2.relationships import derive_bundle_relationships
from archive.storage import INDEPENDENT, LocalObjectStore
from tests.test_event_universe_store import G1, R1, _publish_run, _selection_report
from tests.test_targeter_v2_us_sports import (
    LeagueTestCase,
    polymarket_event,
    polymarket_market,
)
from universe.claims.claim_projection import project_claims, rebuild_bundle
from universe.derive.market_projection import project_market_universe
from universe.derive.market_projection import MarketProjectionError
from universe.ingest.sync import UniverseSync
from universe.store import UniverseStore


def _relations(analysis):
    return {
        (item.left, item.right, item.relationship)
        for item in analysis.relationships
    }


class LeagueClaimProjectionTests(LeagueTestCase):
    def _projected(self, bundle, polymarket_events=None):
        analysis, report, events, markets = self._report(bundle, polymarket_events)
        projection = project_market_universe(
            report, catalog_events=events, catalog_markets=markets
        )
        return analysis, projection

    def _report(self, bundle, polymarket_events=None, *, run=(R1, G1), exclusions=None):
        exclusions = exclusions or {}
        analysis = derive_bundle_relationships(
            bundle, excluded_market_ids=frozenset(exclusions)
        )
        report = _selection_report(*run)
        candidate = report["candidates"][0]
        market_ids = [market.target_id for market in bundle.markets]
        candidate.update(
            bundle_id=bundle.bundle_id,
            sport=bundle.sport,
            game=None,
            topology=None,
            participants=list(bundle.participants),
            participant_keys=list(bundle.participant_keys),
            event_refs=[f"{event.venue}:{event.venue_event_id}" for event in bundle.events],
            market_ids=market_ids,
            eligible_market_ids=[item for item in market_ids if item not in exclusions],
            market_exclusions=exclusions,
            activation_at=isoformat(bundle.activation_at),
            relationship_analysis={
                "relationships": [item.as_record() for item in analysis.relationships]
            },
        )
        moneylines = {
            market.venue: market
            for market in bundle.markets
            if market.market_type == "moneyline_2way"
        }
        report["selection"] = {
            "bundle_ids": [bundle.bundle_id],
            "bundle_count": 1,
            "targets": {
                venue: (
                    [
                        {
                            "target_id": moneylines[venue].target_id,
                            "bundle_id": bundle.bundle_id,
                            "canonical_class": moneylines[venue].canonical_class,
                            "subscription_ids": list(moneylines[venue].subscription_ids),
                            "activation_at": isoformat(bundle.activation_at),
                            "capture_start_at": candidate["capture_start_at"],
                            "source_ref": moneylines[venue].source_ref,
                            "continuity_score": 10.0,
                        }
                    ]
                    if venue in moneylines
                    else []
                )
                for venue in ("kalshi", "polymarket", "limitless")
            },
        }
        # The catalogue holds the adapters' records, written before matching
        # renamed non-reference league events' teams to the reference names.
        raw = {
            (event.venue, event.venue_event_id): event
            for event in self.polymarket(polymarket_events).events
        }
        events = [
            replace(
                raw.get((event.venue, event.venue_event_id), event),
                ties_possible=event.ties_possible,
            ).as_record()
            for event in bundle.events
        ]
        markets = [market.as_record() for market in bundle.markets]
        return analysis, report, events, markets

    def test_a_league_bundle_rebuilds_to_the_relations_the_targeter_recorded(self):
        (bundle,) = self.bundle()[0]
        self.assertIsNotNone(bundle.events[0].league_family)
        analysis, projection = self._projected(bundle)
        rebuilt = rebuild_bundle(
            projection["events"][0],
            projection["venue_events"],
            projection["venue_markets"],
        )
        self.assertIsNotNone(rebuilt)
        self.assertEqual(
            {(e.venue, e.league_family, e.ties_possible) for e in rebuilt.events},
            {(e.venue, e.league_family, e.ties_possible) for e in bundle.events},
        )
        self.assertEqual(
            _relations(derive_bundle_relationships(rebuilt)), _relations(analysis)
        )

    def _tie_possible_bundle(self):
        """A league where a final score can be level, with a half-point spread.

        "Hornets (-0.5)"'s second token pays on a Trail Blazers win *or a tie*,
        so a Trail Blazers moneyline implies it rather than equals it. Rebuilt
        without `ties_possible`, the two read as identical.
        """
        event = polymarket_event()
        event["markets"].append(
            polymarket_market(
                "sp-half", "spreads", "Spread: Hornets (-0.5)",
                ("Hornets", "Trail Blazers"), line=-0.5,
            )
        )
        (bundle,) = self.bundle(polymarket=self.polymarket([event]))[0]
        return replace(
            bundle,
            events=tuple(replace(item, ties_possible=True) for item in bundle.events),
        ), [event]

    def test_a_tie_possible_league_run_projects_without_an_evidence_conflict(self):
        bundle, polymarket_events = self._tie_possible_bundle()
        analysis, projection = self._projected(bundle, polymarket_events)
        relation = {
            (left, right): kind for left, right, kind in _relations(analysis)
        }
        ml = "kalshi:KXNBAGAME-26AUG03PORCHA-POR#claim=0"
        self.assertEqual(relation[(ml, "polymarket:sp-half#claim=1")], "IMPLICATION")
        try:
            claims = project_claims(projection)
        except MarketProjectionError as error:
            self.fail(f"Universe refused a correctly recorded league run: {error}")
        self.assertEqual(claims["relation_shortfall"], 0)

    def test_a_venue_listing_the_teams_in_the_other_order_rebuilds_the_same_relations(self):
        """Team-name variants follow each venue event's own team order.

        Live case: Polymarket listed Cincinnati first and Kalshi's event Clemson
        first; the rebuild paired Cincinnati's moneyline with Clemson's token.
        """
        event = polymarket_event()
        event["teams"] = list(reversed(event["teams"]))
        event["title"] = "Hornets vs. Trail Blazers"
        (bundle,) = self.bundle(polymarket=self.polymarket([event]))[0]
        venues = {item.venue: item.participants for item in bundle.events}
        self.assertNotEqual(venues["kalshi"][0], venues["polymarket"][0])
        analysis, projection = self._projected(bundle, [event])
        rebuilt = rebuild_bundle(
            projection["events"][0], projection["venue_events"], projection["venue_markets"]
        )
        self.assertEqual(_relations(derive_bundle_relationships(rebuilt)), _relations(analysis))
        try:
            project_claims(projection)
        except MarketProjectionError as error:
            self.fail(f"Universe refused a correctly recorded league run: {error}")

    def test_a_league_run_projects_claims_without_an_evidence_conflict(self):
        (bundle,) = self.bundle()[0]
        _analysis, projection = self._projected(bundle)
        claims = project_claims(projection)
        self.assertEqual(claims["relation_shortfall"], 0)
        self.assertEqual(claims["unreconstructed_bundles"], 0)
        self.assertTrue(claims["claim_relations"])


    def test_the_v8_database_refuses_a_league_run_instead_of_storing_it_lossily(self):
        (bundle,) = self.bundle()[0]
        _analysis, report, events, markets = self._report(bundle)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = UniverseStore(root / "universe.sqlite3")
            database.initialize()
            objects = LocalObjectStore(root / "objects", store_id="archive", durability=INDEPENDENT)
            _publish_run(objects, report, catalog_rows=(events, markets))
            result = UniverseSync(database, objects).sync(
                now=datetime(2026, 1, 1, 0, 11, tzinfo=timezone.utc)
            ).as_record()
            self.assertEqual(result["ingested"], 0, result)
            self.assertIn("points-game league venue events", " ".join(result["failures"]))
            runs, _more = database.list_runs()
            self.assertEqual(runs, [])


if __name__ == "__main__":
    unittest.main()
