"""Kalshi soccer: kickoff, team and product evidence, and the matches they allow.

Kalshi's events catalogue carries no kickoff: ``occurrence_datetime`` repeats
the expected expiration, three hours after kickoff for a moneyline and four for
a spread. These shapes keep that offset, hold only the fields the adapter
reads, and pair two invented clubs.
"""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timedelta
from typing import Any

from analysis.masks import IDENTITY
from targeter.v2.adapters import KalshiSportsAdapter, PolymarketSportsAdapter
from targeter.v2.domain import CanonicalMarket, CatalogSnapshot, EventBundle
from targeter.v2.matching import match_events
from targeter.v2.registry import MarketClassRegistry, load_strategy
from targeter.v2.relationships import derive_bundle_relationships
from tests.test_targeter_v2 import NOW, START, STRATEGY_PATH, FakeClient

HOME, AWAY, TIE = "team-home", "team-away", "team-tie"
CREATED = (NOW - timedelta(days=1)).isoformat()
SERIES = {
    "KXCUPGAME": "Cup Game",
    "KXCUPSPREAD": "Cup Spread",
    "KXCUPTOTAL": "Cup Total Goals",
    "KXCUPBTTS": "Cup BTTS",
    "KXCUPSCORE": "Cup Correct Score",
    "KXCUP1H": "Cup 1st Half Winner",
    "KXCUP1HSPREAD": "Cup 1st Half Spread",
    "KXCUPADVANCE": "Cup Game To Advance",
}
SCOPES = {
    "KXCUPGAME": "Game",
    "KXCUPSPREAD": "Spread",
    "KXCUPTOTAL": "Point Total",
    "KXCUPBTTS": "BTTS",
    "KXCUPSCORE": "Correct Score",
    "KXCUP1H": "1st Half Winner",
    "KXCUP1HSPREAD": "1st Half Spread",
    "KXCUPADVANCE": "Game",
}
EXPIRES_AFTER = {"KXCUPSPREAD": 4, "KXCUPTOTAL": 4, "KXCUPBTTS": 4}


def kalshi_market(ticker: str, label: str, start: datetime, hours: int, **strike: Any) -> dict:
    return {
        "ticker": ticker,
        "title": f"{label}?",
        "yes_sub_title": label,
        "no_sub_title": label,
        "status": "active",
        "created_time": CREATED,
        "volume_fp": "90000",
        "last_price_dollars": "0.5",
        "occurrence_datetime": (start + timedelta(hours=hours)).isoformat(),
        "expected_expiration_time": (start + timedelta(hours=hours)).isoformat(),
        "rules_primary": "Settles after 90 minutes plus stoppage time (does not include extra time or penalties).",
        **strike,
    }


def kalshi_event(series: str, start: datetime = START, *, home: str = "Alder", away: str = "Birch") -> dict:
    """One product of one fixture, titled with Kalshi's short team names."""
    ticker = f"{series}-F1"
    hours = EXPIRES_AFTER.get(series, 3)

    def item(suffix: str, label: str, **strike: Any) -> dict:
        return kalshi_market(f"{ticker}-{suffix}", label, start, hours, **strike)

    def team(value: str) -> dict:
        return {"strike_type": "structured", "custom_strike": {"soccer_team": value}}

    if series in {"KXCUPGAME", "KXCUP1H"}:
        markets = [item("ALD", home, **team(HOME)), item("BIR", away, **team(AWAY)), item("TIE", "Tie", **team(TIE))]
    elif series == "KXCUPADVANCE":
        markets = [item("ALD", home, **team(HOME)), item("BIR", away, **team(AWAY))]
    elif series in {"KXCUPSPREAD", "KXCUP1HSPREAD"}:
        markets = [
            item(f"{code}2", f"{name} wins by more than 1.5 goals",
                 strike_type="greater", floor_strike=1.5, custom_strike={"soccer_team": identifier})
            for code, name, identifier in (("ALD", home, HOME), ("BIR", away, AWAY))
        ]
    elif series == "KXCUPTOTAL":
        markets = [item("3", "Over 2.5 goals scored", strike_type="greater", floor_strike=2.5)]
    elif series == "KXCUPBTTS":
        markets = [item("BTTS", "Both Teams To Score")]
    else:
        markets = [
            item(f"ALD{h}BIR{a}", label, strike_type="custom", custom_strike={
                "home_team_id": HOME, "away_team_id": AWAY, "home_score": str(h), "away_score": str(a),
            })
            for h, a, label in ((1, 0, f"{home} wins 1-0"), (0, 1, f"{away} wins 1-0"), (1, 1, "Draw 1-1"))
        ]
    suffix = "" if series in {"KXCUPGAME", "KXCUPADVANCE"} else f": {SCOPES[series]}"
    return {
        "event_ticker": ticker,
        "series_ticker": series,
        "title": f"{home} vs {away}{suffix}",
        "product_metadata": {"competition": "Cup", "competition_scope": SCOPES[series]},
        "markets": markets,
    }


def kalshi_milestone(start: datetime = START, *series: str, identifier: str = "milestone", **changes: Any) -> dict:
    return {
        "id": identifier,
        "start_date": start.isoformat(),
        "details": {"home_team_id": HOME, "away_team_id": AWAY, "tie_id": TIE},
        "primary_event_tickers": [f"{item}-F1" for item in (series or SERIES)],
        "related_event_tickers": [],
        **changes,
    }


def kalshi_team(identifier: str, name: str, gender: str = "male") -> dict:
    return {"id": identifier, "name": name, "type": "soccer_team", "details": {"gender": gender}}


def polymarket_market(identifier: str, label: str, outcomes=("Yes", "No")) -> dict:
    return {
        "id": identifier,
        "groupItemTitle": label,
        "question": label,
        "outcomes": json.dumps(list(outcomes)),
        "clobTokenIds": json.dumps([f"{identifier}-a", f"{identifier}-b"]),
        "active": True,
        "closed": False,
        "acceptingOrders": True,
        "createdAt": CREATED,
        "volumeNum": 30_000,
    }


def polymarket_events(start: datetime = START, *, home: str = "Alder", away: str = "Birch") -> list[dict]:
    def item(identifier: str, title: str, markets: list[dict]) -> dict:
        return {
            "id": identifier, "title": title, "startTime": start.isoformat(),
            "endDate": start.isoformat(), "closed": False, "tags": [{"slug": "soccer"}], "markets": markets,
        }

    return [
        item("p-ml", f"{home} vs. {away}", [
            polymarket_market("p-home", home),
            polymarket_market("p-draw", f"Draw ({home} vs. {away})"),
            polymarket_market("p-away", away),
        ]),
        item("p-more", f"{home} vs. {away} - More Markets", [
            polymarket_market("p-spread", f"{home} (-1.5)", (home, away)),
            polymarket_market("p-total", "O/U 2.5", ("Over", "Under")),
            polymarket_market("p-btts", "Both Teams to Score"),
        ]),
    ]


class SoccerCase(unittest.TestCase):
    def setUp(self) -> None:
        self.strategy = load_strategy(STRATEGY_PATH)
        self.registry = MarketClassRegistry(self.strategy)

    def kalshi(
        self,
        events: list[dict] | None = None,
        milestones: list[dict] | None = None,
        teams: tuple[dict, ...] = (kalshi_team(HOME, "Alder"), kalshi_team(AWAY, "Birch")),
    ) -> CatalogSnapshot:
        def handler(_base, path, params):
            if path == "/series":
                return {"series": [
                    {"category": "Sports", "ticker": ticker, "title": title, "tags": ["Soccer"]}
                    for ticker, title in SERIES.items()
                ]}
            if path == "/events":
                return {"events": [kalshi_event("KXCUPGAME")] if events is None else events, "cursor": ""}
            if path == "/milestones":
                return {"milestones": [kalshi_milestone()] if milestones is None else milestones, "cursor": ""}
            self.assertEqual(path, "/structured_targets")
            return {"structured_targets": [item for item in teams if item["id"] in params["ids"]], "cursor": ""}

        self.client = FakeClient(handler)
        return KalshiSportsAdapter(self.registry).discover(self.client, now=NOW)

    def polymarket(self, events: list[dict] | None = None) -> CatalogSnapshot:
        def handler(_base, _path, params):
            page = polymarket_events() if events is None else events
            return {"events": page if params["tag_slug"] == "soccer" else [], "next_cursor": "LTE="}

        return PolymarketSportsAdapter(self.registry).discover(FakeClient(handler), now=NOW)

    def bundles(self, kalshi: CatalogSnapshot, polymarket: CatalogSnapshot) -> tuple[EventBundle, ...]:
        return match_events(
            (kalshi, polymarket),
            tolerance_seconds=self.strategy.event_time_tolerance_seconds,
            minimum_venues=2,
        )[0]

    def codes(self, snapshot: CatalogSnapshot) -> list[str]:
        return [item.code for item in snapshot.classification_diagnostics]


class PolymarketDrawTests(SoccerCase):
    """Polymarket labels the draw `Draw (Home vs. Away)`, never a bare `Draw`."""

    def sides(self, events: list[dict]) -> dict[str, str | None]:
        return {
            item.venue_market_id: item.parameters.get("side")
            for item in self.polymarket(events).markets
            if item.canonical_class == "soccer.moneyline_3way"
        }

    def test_the_draw_is_kept_and_is_neither_team_winning(self) -> None:
        for home, away in (
            ("Alder", "Birch"),
            ("Alder (UAE)", "Birch SSC"),
            ("Alder Wanderers FC", "FC Birch United"),
            ("1. Älder 04", "Birch & Cedar"),
        ):
            with self.subTest(home=home, away=away):
                self.assertEqual(
                    self.sides(polymarket_events(home=home, away=away)),
                    {"p-home": "home", "p-draw": "draw", "p-away": "away"},
                )

    def test_a_draw_naming_another_fixture_is_not_this_games_draw(self) -> None:
        for label in ("Draw (Alder vs. Cedar)", "Draw (Alder)", "Draw at halftime (Alder vs. Birch)", "No draw"):
            with self.subTest(label=label):
                events = polymarket_events()
                events[0]["markets"][1] = polymarket_market("p-draw", label)
                self.assertEqual(self.sides(events), {"p-home": "home", "p-away": "away"})


class SoccerMatchTests(SoccerCase):
    def test_a_fixture_listed_with_equal_names_joins_at_kickoff(self) -> None:
        kalshi = self.kalshi([kalshi_event("KXCUPGAME"), kalshi_event("KXCUPSPREAD")])
        self.assertEqual({event.activation_at for event in kalshi.events}, {START})
        bundles = self.bundles(kalshi, self.polymarket())
        self.assertEqual([{event.venue for event in item.events} for item in bundles], [{"kalshi", "polymarket"}])
        self.assertEqual(bundles[0].activation_at, START)

    def test_official_team_names_join_when_the_title_is_short(self) -> None:
        names = {"home": "Alder Wanderers FC", "away": "Birch United"}
        kalshi = self.kalshi(teams=(kalshi_team(HOME, "Alder Wanderers"), kalshi_team(AWAY, "FC Birch United")))
        bundles = self.bundles(kalshi, self.polymarket(polymarket_events(**names)))
        self.assertEqual(len(bundles), 1)
        self.assertEqual(bundles[0].participant_keys, ("alder wanderers", "birch united"))

    def test_the_horizon_is_measured_from_kickoff(self) -> None:
        kickoff = NOW + timedelta(seconds=self.strategy.discovery_horizon_seconds) - timedelta(hours=1)
        kalshi = self.kalshi([kalshi_event("KXCUPGAME", kickoff)], [kalshi_milestone(kickoff)])
        self.assertEqual([event.activation_at for event in kalshi.events], [kickoff])

    def test_another_match_between_the_clubs_is_not_paired_by_its_expiration(self) -> None:
        # Kicks off three hours before the Polymarket match, so its expected
        # expiration is that match's kickoff.
        earlier = START + timedelta(hours=2)
        later = earlier + timedelta(hours=3)
        kalshi = self.kalshi([kalshi_event("KXCUPGAME", earlier)], [kalshi_milestone(earlier)])
        self.assertEqual(len(kalshi.events), 1)
        self.assertEqual(self.bundles(kalshi, self.polymarket(polymarket_events(later))), ())

    def test_a_womens_fixture_never_takes_the_mens_event_at_the_same_kickoff(self) -> None:
        women = tuple(kalshi_team(*item, gender="female") for item in ((HOME, "Alder"), (AWAY, "Birch (women)")))
        kalshi = self.kalshi(teams=women)
        self.assertEqual(len(kalshi.events), 1)
        self.assertEqual(self.bundles(kalshi, self.polymarket()), ())
        named = polymarket_events(home="Alder Women", away="Birch FC Women")
        self.assertEqual(len(self.bundles(kalshi, self.polymarket(named))), 1)

    def test_every_full_time_product_carries_the_same_claim_as_its_polymarket_twin(self) -> None:
        # Digits in a club name must not be read as a line or a score.
        names = {"home": "Alder 04", "away": "1. FC Birch 1907"}
        kalshi = self.kalshi(
            [kalshi_event(series) for series in ("KXCUPGAME", "KXCUPSPREAD", "KXCUPTOTAL", "KXCUPBTTS", "KXCUPSCORE")],
            teams=(kalshi_team(HOME, names["home"]), kalshi_team(AWAY, names["away"])),
        )
        (bundle,) = self.bundles(kalshi, self.polymarket(polymarket_events(**names)))
        equivalent = {
            tuple(sorted((item.left, item.right)))
            for item in derive_bundle_relationships(bundle).relationships
            if item.relationship == IDENTITY and item.left_venue != item.right_venue
        }
        self.assertEqual(equivalent, {
            ("kalshi:KXCUPGAME-F1-ALD#claim=0", "polymarket:p-home#claim=0"),
            ("kalshi:KXCUPGAME-F1-BIR#claim=0", "polymarket:p-away#claim=0"),
            ("kalshi:KXCUPGAME-F1-TIE#claim=0", "polymarket:p-draw#claim=0"),
            ("kalshi:KXCUPSPREAD-F1-ALD2#claim=0", "polymarket:p-spread#claim=0"),
            ("kalshi:KXCUPTOTAL-F1-3#claim=0", "polymarket:p-total#claim=0"),
            ("kalshi:KXCUPBTTS-F1-BTTS#claim=0", "polymarket:p-btts#claim=0"),
        })


class KalshiSoccerAdapterTests(SoccerCase):
    def market(self, snapshot: CatalogSnapshot, suffix: str) -> CanonicalMarket:
        return next(item for item in snapshot.markets if item.venue_market_id.endswith(suffix))

    def test_products_are_read_from_competition_scope(self) -> None:
        kalshi = self.kalshi([kalshi_event(series) for series in SERIES if series != "KXCUPADVANCE"])
        self.assertEqual(
            {market.venue_event_id: market.canonical_class for market in kalshi.markets},
            {
                "KXCUPGAME-F1": "soccer.moneyline_3way",
                "KXCUPSPREAD-F1": "soccer.spread",
                "KXCUPTOTAL-F1": "soccer.total_goals",
                "KXCUPBTTS-F1": "soccer.both_teams_to_score",
                "KXCUPSCORE-F1": "soccer.correct_score",
            },
        )

    def test_an_away_win_score_keeps_home_and_away_goals(self) -> None:
        kalshi = self.kalshi([kalshi_event("KXCUPSCORE")])
        self.assertEqual(
            {item.outcome_labels[0]: (item.parameters["home_goals"], item.parameters["away_goals"])
             for item in kalshi.markets},
            {"Alder wins 1-0": (1, 0), "Birch wins 1-0": (0, 1), "Draw 1-1": (1, 1)},
        )

    def test_a_game_without_a_draw_is_not_a_three_way_moneyline(self) -> None:
        kalshi = self.kalshi([kalshi_event("KXCUPADVANCE")])
        self.assertEqual((kalshi.events, self.codes(kalshi)), ((), ["soccer_moneyline_not_three_way"]))

    def test_a_fixture_without_one_known_kickoff_is_reported_not_guessed(self) -> None:
        twin = kalshi_milestone(START + timedelta(hours=1), identifier="twin")
        for code, milestones in (
            ("soccer_milestone_missing", []),
            ("soccer_milestone_ambiguous", [kalshi_milestone(), twin]),
            ("soccer_milestone_without_start", [kalshi_milestone(start_date=None)]),
        ):
            with self.subTest(code=code):
                kalshi = self.kalshi(milestones=milestones)
                self.assertEqual((kalshi.events, self.codes(kalshi)), ((), [code]))
                self.assertTrue(kalshi.complete)

    def test_a_fixture_naming_no_product_is_reported(self) -> None:
        event = {**kalshi_event("KXCUPGAME"), "product_metadata": {"competition": "Cup"}}
        kalshi = self.kalshi([event])
        self.assertEqual((kalshi.events, self.codes(kalshi)), ((), ["soccer_competition_scope_missing"]))

    def test_teams_must_resolve_to_one_squad(self) -> None:
        for teams in (
            (kalshi_team(HOME, "Alder"),),
            (kalshi_team(HOME, "Alder"), kalshi_team(AWAY, "Birch", gender="female")),
            (kalshi_team(HOME, "Alder"), kalshi_team(AWAY, "Birch", gender="")),
            (kalshi_team(HOME, "Alder"), kalshi_team(AWAY, "Alder FC")),
        ):
            with self.subTest(teams=teams):
                kalshi = self.kalshi(teams=teams)
                self.assertEqual((kalshi.events, self.codes(kalshi)), ((), ["soccer_team_unresolved"]))

    def test_a_market_naming_another_team_is_dropped(self) -> None:
        event = kalshi_event("KXCUPSPREAD")
        event["markets"][0]["custom_strike"] = {"soccer_team": "someone-else"}
        kalshi = self.kalshi([event])
        self.assertEqual([item.parameters["side"] for item in kalshi.markets], ["away"])

    def test_only_teams_of_fixtures_in_the_window_are_requested(self) -> None:
        far = NOW + timedelta(days=30)
        self.kalshi([kalshi_event("KXCUPGAME", far)], [kalshi_milestone(far)])
        self.assertNotIn("/structured_targets", [path for _base, path, _params in self.client.calls])


if __name__ == "__main__":
    unittest.main()
