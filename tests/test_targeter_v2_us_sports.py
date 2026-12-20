"""Points-game leagues (NBA, NFL, NHL, college): adapters, matching, masks.

Vendor shapes here are hand-authored and carry only the fields the adapters
read. Team names deliberately differ between venues the way they do live
(Kalshi ``Portland``, Polymarket ``Trail Blazers``) so matching is exercised
on structured evidence rather than on equal strings.
"""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from analysis.masks import IDENTITY, MUTUAL_EXCLUSION, compile_mask, relationship
from analysis.outcome_space import build_points_space, points_outcome_key
from targeter.v2.adapters import KalshiSportsAdapter, PolymarketSportsAdapter
from targeter.v2.domain import CatalogSnapshot
from targeter.v2.matching import match_events
from targeter.v2.parsing import leagues
from targeter.v2.registry import (
    DEFAULT_CATALOGUE_PATH,
    MarketClassRegistry,
    StrategyError,
    load_catalogue,
    load_strategy,
)
from targeter.v2.relationships import derive_bundle_relationships
from targeter.v2.selection import select_targets

ROOT = Path(__file__).resolve().parents[1]
STRATEGY_PATH = ROOT / "configs" / "targeter_v2.json"
NOW = datetime(2026, 8, 3, 12, 0, tzinfo=timezone.utc)
START = NOW + timedelta(minutes=50)
CREATED = "2026-08-01T00:00:00Z"
KALSHI = "https://external-api.kalshi.com/trade-api/v2"
POLYMARKET = "https://gamma-api.polymarket.com"


class FakeClient:
    def __init__(self, handler):
        self.handler = handler
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.network_requests = 0
        self.cache_hits = 0

    def get_json(self, base_url, path, *, params=None, headers=None):
        self.network_requests += 1
        arguments = dict(params or {})
        self.calls.append((base_url, path, arguments))
        return self.handler(base_url, path, arguments)


def iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def kalshi_market(ticker: str, subtitle: str, *, strike=None, strike_type="structured") -> dict:
    market = {
        "ticker": ticker,
        "title": subtitle,
        "yes_sub_title": subtitle,
        "status": "active",
        "created_time": CREATED,
        "volume_fp": "40000",
        "last_price_dollars": "0.5",
        "strike_type": strike_type,
    }
    if strike is not None:
        market["floor_strike"] = strike
    return market


def kalshi_events(start: datetime = START) -> list[dict]:
    """One NBA fixture listed as Kalshi lists it: game, spread, total."""
    base = "26AUG03PORCHA"
    return [
        {
            "event_ticker": f"KXNBAGAME-{base}",
            "series_ticker": "KXNBAGAME",
            "title": "Portland vs Charlotte",
            "sub_title": "POR vs CHA (Aug 3)",
            "markets": [
                kalshi_market(f"KXNBAGAME-{base}-POR", "Portland"),
                kalshi_market(f"KXNBAGAME-{base}-CHA", "Charlotte"),
            ],
        },
        {
            "event_ticker": f"KXNBASPREAD-{base}",
            "series_ticker": "KXNBASPREAD",
            "title": "Portland vs Charlotte: Spread",
            "sub_title": "POR vs CHA (Aug 3)",
            "markets": [
                kalshi_market(
                    f"KXNBASPREAD-{base}-CHA6", "Charlotte wins by over 5.5 points",
                    strike=5.5, strike_type="greater",
                ),
                # An integer line can push; it is not a market this class reads.
                kalshi_market(
                    f"KXNBASPREAD-{base}-CHA5", "Charlotte wins by over 5 points",
                    strike=5, strike_type="greater",
                ),
                # The ticker's team code disagrees with the subtitle's team.
                kalshi_market(
                    f"KXNBASPREAD-{base}-POR8", "Charlotte wins by over 7.5 points",
                    strike=7.5, strike_type="greater",
                ),
            ],
        },
        {
            "event_ticker": f"KXNBATOTAL-{base}",
            "series_ticker": "KXNBATOTAL",
            "title": "Portland vs Charlotte: Total Points",
            "sub_title": "POR vs CHA (Aug 3)",
            "markets": [
                kalshi_market(
                    f"KXNBATOTAL-{base}-212", "Over 211.5 points", strike=211.5, strike_type="greater",
                ),
            ],
        },
    ]


def kalshi_milestones(start: datetime = START, *, league: str = "NBA") -> list[dict]:
    base = "26AUG03PORCHA"
    return [
        {
            "id": "milestone-por-cha",
            "title": "POR Trail Blazers at CHA Hornets",
            "start_date": iso(start),
            "details": {"league": league, "main_game_event_ticker": f"KXNBAGAME-{base}"},
            "primary_event_tickers": [f"KXNBAGAME-{base}", f"KXNBASPREAD-{base}", f"KXNBATOTAL-{base}"],
            "related_event_tickers": [],
        }
    ]


def kalshi_handler(events: list[dict], milestones: list[dict]):
    def handler(_base, path, _params):
        if path == "/series":
            return {
                "series": [
                    {"ticker": ticker, "title": title, "category": "Sports", "tags": ["Basketball"]}
                    for ticker, title in (
                        ("KXNBAGAME", "NBA Game"),
                        ("KXNBASPREAD", "NBA Spread"),
                        ("KXNBATOTAL", "NBA Total"),
                    )
                ]
            }
        if path == "/milestones":
            return {"milestones": milestones, "cursor": ""}
        if path == "/events":
            return {"events": events, "cursor": ""}
        raise AssertionError(path)

    return handler


def polymarket_market(identifier: str, market_type: str, question: str, outcomes, *, line=None) -> dict:
    market = {
        "id": identifier,
        "question": question,
        "sportsMarketType": market_type,
        "outcomes": json.dumps(list(outcomes)),
        "clobTokenIds": json.dumps([f"{identifier}-a", f"{identifier}-b"]),
        "active": True,
        "closed": False,
        "acceptingOrders": True,
        "createdAt": CREATED,
        "volumeNum": 30000,
    }
    if line is not None:
        market["line"] = line
    return market


def polymarket_event(start: datetime = START, *, team_league: str = "nba") -> dict:
    return {
        "id": "pm-por-cha",
        "title": "Trail Blazers vs. Hornets",
        "startTime": iso(start),
        "endDate": iso(start),
        "tags": [{"slug": "sports"}, {"slug": "nba"}, {"slug": "basketball"}],
        "teams": [
            {"name": "Trail Blazers", "alias": "Portland Trail Blazers", "abbreviation": "por", "league": team_league},
            {"name": "Hornets", "alias": "Charlotte Hornets", "abbreviation": "cha", "league": team_league},
        ],
        "markets": [
            polymarket_market("ml", "moneyline", "Trail Blazers vs. Hornets", ("Trail Blazers", "Hornets")),
            polymarket_market(
                "sp", "spreads", "Spread: Hornets (-5.5)", ("Hornets", "Trail Blazers"), line=-5.5,
            ),
            # The handicap names the second outcome: orientation is not provable.
            polymarket_market(
                "sp-bad", "spreads", "Spread: Trail Blazers (-3.5)", ("Hornets", "Trail Blazers"), line=-3.5,
            ),
            polymarket_market(
                "tot", "totals", "Trail Blazers vs. Hornets: O/U 211.5", ("Over", "Under"), line=211.5,
            ),
            polymarket_market("pts", "points", "Player points", ("Yes", "No")),
        ],
    }


def polymarket_handler(events: list[dict]):
    def handler(_base, path, params):
        if path != "/events/keyset":
            raise AssertionError(path)
        return {"events": events if params.get("tag_slug") == "nba" else [], "next_cursor": "LTE="}

    return handler


class LeagueTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.strategy = load_strategy(STRATEGY_PATH)
        self.registry = MarketClassRegistry(self.strategy)

    def kalshi(self, events=None, milestones=None) -> CatalogSnapshot:
        client = FakeClient(
            kalshi_handler(
                kalshi_events() if events is None else events,
                kalshi_milestones() if milestones is None else milestones,
            )
        )
        return KalshiSportsAdapter(self.registry).discover(client, now=NOW)

    def polymarket(self, events=None) -> CatalogSnapshot:
        client = FakeClient(polymarket_handler([polymarket_event()] if events is None else events))
        return PolymarketSportsAdapter(self.registry).discover(client, now=NOW)

    def bundle(self, kalshi=None, polymarket=None):
        bundles, rejections = match_events(
            (self.kalshi() if kalshi is None else kalshi, self.polymarket() if polymarket is None else polymarket),
            tolerance_seconds=self.strategy.event_time_tolerance_seconds,
            minimum_venues=2,
        )
        return bundles, rejections


class KalshiLeagueAdapterTests(LeagueTestCase):
    def test_start_comes_from_the_milestone_and_claims_from_codes(self) -> None:
        snapshot = self.kalshi()
        self.assertEqual({event.league_family for event in snapshot.events}, {"nba"})
        for event in snapshot.events:
            self.assertEqual(event.activation_at, START)
            self.assertEqual(event.participants, ("Portland", "Charlotte"))
            self.assertIn("Trail Blazers", event.participant_variants[0])
            self.assertIn("CHA", event.participant_variants[1])
            self.assertFalse(event.ties_possible)
        claims = {market.venue_market_id: market.parameters["claims"] for market in snapshot.markets}
        self.assertEqual(claims["KXNBAGAME-26AUG03PORCHA-CHA"], [{"token": 0, "kind": "win", "side": 1}])
        self.assertEqual(
            claims["KXNBASPREAD-26AUG03PORCHA-CHA6"],
            [{"token": 0, "kind": "cover", "side": 1, "handicap": -5.5}],
        )
        self.assertEqual(claims["KXNBATOTAL-26AUG03PORCHA-212"], [{"token": 0, "kind": "over", "line": 211.5}])

    def test_push_lines_and_disagreeing_codes_are_not_read(self) -> None:
        tickers = {market.venue_market_id for market in self.kalshi().markets}
        self.assertNotIn("KXNBASPREAD-26AUG03PORCHA-CHA5", tickers)
        self.assertNotIn("KXNBASPREAD-26AUG03PORCHA-POR8", tickers)

    def test_an_event_without_its_milestone_is_reported_not_guessed(self) -> None:
        snapshot = self.kalshi(milestones=[])
        self.assertEqual(snapshot.events, ())
        self.assertEqual(
            {item.code for item in snapshot.classification_diagnostics}, {"league_milestone_missing"}
        )

    def test_a_milestone_from_another_league_is_rejected(self) -> None:
        snapshot = self.kalshi(milestones=kalshi_milestones(league="NCAAMB"))
        self.assertEqual(snapshot.events, ())
        self.assertEqual(
            {item.code for item in snapshot.classification_diagnostics}, {"league_milestone_mismatch"}
        )


class PolymarketLeagueAdapterTests(LeagueTestCase):
    def test_teams_resolve_and_a_spread_belongs_to_the_team_its_question_names(self) -> None:
        snapshot = self.polymarket()
        (event,) = snapshot.events
        self.assertEqual(event.participants, ("Trail Blazers", "Hornets"))
        self.assertIn("Portland Trail Blazers", event.participant_variants[0])
        claims = {market.venue_market_id: market.parameters["claims"] for market in snapshot.markets}
        self.assertEqual(set(claims), {"ml", "sp", "tot"})
        self.assertEqual(
            claims["sp"],
            [
                {"token": 0, "kind": "cover", "side": 1, "handicap": -5.5},
                {"token": 1, "kind": "cover", "side": 0, "handicap": 5.5},
            ],
        )
        self.assertEqual(
            claims["ml"],
            [{"token": 0, "kind": "win", "side": 0}, {"token": 1, "kind": "win", "side": 1}],
        )

    def test_a_tag_without_matching_team_leagues_is_reported(self) -> None:
        snapshot = self.polymarket([polymarket_event(team_league="cbb")])
        self.assertEqual(snapshot.events, ())
        self.assertEqual(
            {item.code for item in snapshot.classification_diagnostics}, {"league_team_mismatch"}
        )


class LeagueMatchingTests(LeagueTestCase):
    def test_differently_named_teams_join_on_league_time_and_names(self) -> None:
        bundles, _rejections = self.bundle()
        (bundle,) = bundles
        self.assertEqual(bundle.sport, "basketball")
        self.assertEqual(bundle.participants, ("Portland", "Charlotte"))
        self.assertEqual(set(bundle.venues), {"kalshi", "polymarket"})
        polymarket = next(event for event in bundle.events if event.venue == "polymarket")
        self.assertEqual(polymarket.participants, ("Portland", "Charlotte"))

    def test_fixtures_outside_the_time_tolerance_stay_apart(self) -> None:
        late = self.polymarket([polymarket_event(START + timedelta(hours=1))])
        bundles, rejections = self.bundle(polymarket=late)
        self.assertEqual(bundles, ())
        self.assertIn("fewer_than_minimum_venues", {item.reason for item in rejections})

    def test_two_equally_supported_fixtures_are_ambiguous(self) -> None:
        events = kalshi_events()
        twin = copy.deepcopy(events[0])
        twin["event_ticker"] = "KXNBAGAME-26AUG03PORCHA2"
        for market in twin["markets"]:
            market["ticker"] = market["ticker"].replace("PORCHA", "PORCHA2")
        milestones = kalshi_milestones() + [
            {
                "id": "milestone-twin",
                "title": "POR Trail Blazers at CHA Hornets",
                "start_date": iso(START + timedelta(minutes=5)),
                "details": {"league": "NBA"},
                "primary_event_tickers": ["KXNBAGAME-26AUG03PORCHA2"],
            }
        ]
        bundles, rejections = self.bundle(kalshi=self.kalshi(events + [twin], milestones))
        self.assertIn("league_fixture_ambiguous", {item.reason for item in rejections})
        self.assertFalse(any("polymarket" in bundle.venues for bundle in bundles))

    def test_token_exact_names_separate_a_school_from_its_state_school(self) -> None:
        left = (("South Dakota", "SDAK"), ("South Dakota St.", "SDST"))
        right = (("South Dakota", "Coyotes", "sdak"), ("South Dakota State", "Jackrabbits", "sdkst"))
        pairings = leagues.team_pairings(right, left)
        self.assertEqual(len(pairings), 2, "both orders agree at prefix strength")
        chosen = leagues.dominant(pairings)
        self.assertIsNotNone(chosen)
        self.assertEqual(pairings[chosen][0], (0, 1))

    def test_names_agree_on_prefixes_but_not_on_different_teams_of_one_city(self) -> None:
        self.assertTrue(leagues.names_agree("Los Angeles L", "Los Angeles Lakers"))
        self.assertTrue(leagues.names_agree("Ohio St.", "Ohio State Buckeyes"))
        self.assertFalse(leagues.names_agree("Los Angeles L", "Los Angeles Clippers"))


class LeagueRelationshipTests(LeagueTestCase):
    def test_cross_venue_identities_follow_teams_not_positions(self) -> None:
        (bundle,) = self.bundle()[0]
        analysis = derive_bundle_relationships(bundle)
        identities = {
            frozenset((item.left, item.right))
            for item in analysis.relationships
            if item.relationship == IDENTITY and item.cross_venue
        }
        kalshi = "kalshi:KXNBA{}-26AUG03PORCHA-{}#claim=0"
        self.assertIn(
            frozenset((kalshi.format("GAME", "CHA"), "polymarket:ml#claim=1")), identities
        )
        self.assertIn(
            frozenset((kalshi.format("GAME", "POR"), "polymarket:ml#claim=0")), identities
        )
        self.assertIn(
            frozenset((kalshi.format("SPREAD", "CHA6"), "polymarket:sp#claim=0")), identities
        )
        self.assertIn(
            frozenset((kalshi.format("TOTAL", "212"), "polymarket:tot#claim=0")), identities
        )
        (space,) = analysis.spaces
        self.assertEqual(space.coverage, "EXHAUSTIVE")

    def test_a_tie_belongs_to_neither_team_where_the_sport_allows_one(self) -> None:
        space = build_points_space(
            "b", home="A", away="B", margin_thresholds=[0.0, 2.5], total_thresholds=[], ties_possible=True,
        )
        home = compile_mask({"market_type": "moneyline_2way", "target_id": "h", "predicate": "margin_gt", "threshold": 0.0}, space)
        away = compile_mask({"market_type": "moneyline_2way", "target_id": "a", "predicate": "margin_lt", "threshold": 0.0}, space)
        self.assertEqual(relationship(home, away), MUTUAL_EXCLUSION)
        self.assertEqual(len(home.outcome_keys | away.outcome_keys), len(space.outcomes) - 1)
        self.assertIn(points_outcome_key(space, 10, 10), space.keys)

    def test_every_final_score_settles_to_exactly_one_consistent_class(self) -> None:
        margins, totals = [0.0, -5.5, 5.5, 12.5], [180.5, 211.5, 230.5]
        space = build_points_space(
            "b", home="A", away="B", margin_thresholds=margins, total_thresholds=totals, ties_possible=False,
        )
        claims = [("margin_gt", value) for value in margins] + [("margin_lt", value) for value in margins]
        claims += [("total_gt", value) for value in totals] + [("total_lt", value) for value in totals]
        masks = [
            (predicate, threshold, compile_mask(
                {"market_type": "point_spread" if predicate.startswith("margin") else "total_points",
                 "target_id": f"{predicate}{threshold}", "predicate": predicate, "threshold": threshold},
                space,
            ))
            for predicate, threshold in claims
        ]
        for home in range(0, 160, 3):
            for away in range(0, 160, 7):
                key = points_outcome_key(space, home, away)
                if home == away:
                    self.assertIsNone(key)
                    continue
                self.assertIsNotNone(key, (home, away))
                margin, total = home - away, home + away
                for predicate, threshold, mask in masks:
                    value = margin if predicate.startswith("margin") else total
                    expected = value > threshold if predicate.endswith("gt") else value < threshold
                    self.assertEqual(key in mask.outcome_keys, expected, (home, away, predicate, threshold))

    def test_an_off_breakpoint_threshold_does_not_resolve(self) -> None:
        space = build_points_space(
            "b", home="A", away="B", margin_thresholds=[0.0], total_thresholds=[200.5], ties_possible=False,
        )
        mask = compile_mask({"market_type": "total_points", "target_id": "x", "predicate": "total_gt", "threshold": 201.5}, space)
        self.assertFalse(mask.derivable)


class LeagueSelectionTests(LeagueTestCase):
    def test_the_moneyline_gate_counts_two_way_moneylines(self) -> None:
        selection = select_targets(
            (self.kalshi(), self.polymarket()), strategy=self.strategy, now=NOW,
        )
        candidate = next(item for item in selection.candidates if item.bundle.sport == "basketball")
        self.assertGreater(candidate.as_record()["admission"]["combined_moneyline_volume_usd"], 25_000)
        self.assertTrue(candidate.eligible, candidate.as_record()["rejection_reasons"])


class LeagueCatalogueTests(unittest.TestCase):
    def load_with(self, mutate) -> None:
        document = json.loads(DEFAULT_CATALOGUE_PATH.read_text(encoding="utf-8"))
        mutate(document)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "catalogue.json"
            path.write_text(json.dumps(document), encoding="utf-8")
            load_catalogue(path)

    def league(self, document, identifier="nba"):
        return next(item for item in document["league_families"] if item["id"] == identifier)

    def test_shipped_catalogue_loads_its_leagues(self) -> None:
        catalogue = load_catalogue()
        self.assertEqual(
            {family.id for family in catalogue.league_families},
            {"nba", "ncaa_mens_basketball", "nfl", "ncaa_football", "nhl"},
        )

    def test_polymarket_products_map_only_by_sports_market_type(self) -> None:
        def mutate(document):
            self.league(document)["venue_products"]["polymarket"][0]["field"] = "group_title"

        with self.assertRaisesRegex(StrategyError, "unallowed field"):
            self.load_with(mutate)

    def test_each_venue_needs_exactly_one_moneyline(self) -> None:
        def mutate(document):
            products = self.league(document)["venue_products"]["kalshi"]
            products[:] = [item for item in products if item["canonical_class"] != "basketball.moneyline"]

        with self.assertRaisesRegex(StrategyError, "exactly one moneyline_2way"):
            self.load_with(mutate)

    def test_points_classes_take_no_title_patterns(self) -> None:
        def mutate(document):
            definition = next(item for item in document["market_classes"] if item["id"] == "basketball.total")
            definition["venue_patterns"] = {"kalshi": {"series_title": ["total"]}}

        with self.assertRaisesRegex(StrategyError, "points classes take no venue_patterns"):
            self.load_with(mutate)

    def test_a_team_league_cannot_belong_to_two_leagues(self) -> None:
        def mutate(document):
            self.league(document, "nfl")["polymarket_team_leagues"] = ["nba"]

        with self.assertRaisesRegex(StrategyError, "collides across leagues"):
            self.load_with(mutate)


if __name__ == "__main__":
    unittest.main()
