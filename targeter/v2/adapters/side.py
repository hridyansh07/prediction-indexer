"""Structured sports catalogues for capture-only venues."""

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone

from targeter.v2.models import ActivationEvidence, CanonicalEvent, CanonicalMarket, CatalogSnapshot, canonical_participant, parse_timestamp
from targeter.v2.parsing.leagues import half_point_line, unique_names
from targeter.v2.registry import Strategy
from .common import _data, _participants_usable


def _event(venue, identifier, league, family, teams, start, field, raw):
    names = tuple(team[0] for team in teams)
    if not _participants_usable(names) or not start:
        raise ValueError("invalid participants or kickoff")
    soccer = family == "soccer"
    return CanonicalEvent(
        venue, identifier, "soccer" if soccer else "american_football", league,
        " vs ".join(names), names, start, "open", f"{venue}:{identifier}",
        league_family=None if soccer else family, participant_variants=() if soccer else teams,
        ties_possible=None if soccer else True, raw=raw,
        activation_evidence=(ActivationEvidence(start, "structured", field, True),),
    )


def _market(event, raw, identifier, ids, labels, kind, parameters):
    soccer = event.sport == "soccer"
    product = {"moneyline": "moneyline_3way" if soccer else "moneyline_2way",
               "spread": "spread" if soccer else "point_spread",
               "total": "total_goals" if soccer else "total_points"}[kind]
    return CanonicalMarket(
        event.venue, str(identifier), event.venue_event_id,
        f"{event.sport}.{product if soccer else kind}", product,
        "regulation_fulltime" if soccer else "full_game", raw.get("title") or event.title,
        parameters, ids, labels, "open", True, created_at=parse_timestamp(raw.get("createdAt")),
        source_ref=f"{event.venue}:{identifier}", raw=raw,
    )


def _description(item):
    return dict(part.split(":", 1) for part in item["description"].split("|"))


@dataclass(frozen=True)
class HyperliquidAdapter:
    strategy: Strategy
    venue = "hyperliquid"

    def discover(self, client, *, now):
        data = _data(client.get_json("https://api.hyperliquid.xyz", "/info",
                                     post_json={"type": "outcomeMeta"}))
        config = self.strategy.side_catalogue
        outcomes = {item["outcome"]: item for item in data["outcomes"]
                    if item.get("venue") == config["hyperliquid_deployer"]}
        events, markets, notes = [], [], []
        for item in [*outcomes.values(), *data["questions"]]:
            if item["name"] not in ("template:sportsContestWinner", "template:sportsContestResult"):
                continue
            soccer = item["name"] == "template:sportsContestResult"
            key = "question" if soccer else "outcome"
            ref = f"{key}:{item[key]}"
            try:
                fields = _description(item)
                league = fields["competition"]
                family = config[self.venue].get(league)
                if not family or soccer != (family == "soccer"):
                    notes.append(f"unsupported_competition:{ref}")
                    continue
                start = datetime.strptime(fields["scheduledStart"], "%Y%m%d-%H%M").replace(tzinfo=timezone.utc)
                teams = tuple(unique_names(fields["participant" + side], fields.get("shortName" + side))
                              for side in "AB")
                event = _event(self.venue, ref, league, family, teams, start, "scheduledStart", item)
                if event.sport not in self.strategy.sports:
                    continue
                if soccer:
                    legs = [outcomes[n] for n in item["namedOutcomes"]]
                    if ([leg["name"] for leg in legs] != ["template:sportsContestParticipant2",
                            "template:sportsContestDraw2", "template:sportsContestParticipant2"]
                            or item.get("fallbackOutcome") in item["namedOutcomes"]
                            or tuple(canonical_participant(_description(leg)["participant"]) for leg in legs[::2]) != tuple(map(canonical_participant, event.participants))):
                        raise ValueError("unresolved soccer outcomes")
                else:
                    legs = [item]
                group = []
                for index, leg in enumerate(legs):
                    number = leg["outcome"]
                    labels = tuple(side["name"] for side in leg["sideSpecs"])
                    expected = ("Yes", "No") if soccer else ("template:{shortNameA}", "template:{shortNameB}")
                    if labels != expected or type(number) is not int or number < 0:
                        raise ValueError("unsupported sides")
                    group.append(_market(event, leg, number, (f"#{number}0", f"#{number}1"),
                                         labels if soccer else event.participants, "moneyline",
                                         {"side": ("home", "draw", "away")[index]} if soccer else {}))
                events.append(event)
                markets.extend(group)
            except (IndexError, KeyError, TypeError, ValueError):
                notes.append(f"unsupported_contest:{ref}")
        return CatalogSnapshot(self.venue, tuple(events), tuple(markets), diagnostics=tuple(notes), requests=1)


@dataclass(frozen=True)
class PredictfunAdapter:
    strategy: Strategy
    venue = "predictfun"

    def discover(self, client, *, now):
        key = os.environ.get("PREDICT_FUN_KEY")
        if not key:
            raise ValueError("PREDICT_FUN_KEY required")
        params = {"status": "OPEN", "marketVariants": "SPORTS_MATCH,SPORTS_TEAM_MATCH",
                  "first": 100, "includeStats": "true"}
        seen = set()
        events, markets, notes = [], [], []
        while True:
            try:
                page = _data(client.get_json("https://api.predict.fun", "/v1/categories",
                                             params=dict(params), headers={"x-api-key": key}))
                if (key in json.dumps(page, ensure_ascii=False) or page.get("success") is False
                        or not isinstance(page["data"], list)):
                    raise ValueError("invalid response")
            except Exception:
                raise ValueError("predict.fun category request failed") from None
            for category in page["data"]:
                ref = str(category["id"])
                teams = category.get("teams")
                if not teams or len(teams) != 2 or not all(t.get("name") for t in teams):
                    notes.append(f"teams_unresolved:{ref}")
                    continue
                league = teams[0].get("league")
                family = self.strategy.side_catalogue[self.venue].get(league)
                if not family or league != teams[1].get("league"):
                    notes.append(f"unsupported_league:{ref}")
                    continue
                variants = tuple(unique_names(t["name"], t.get("alias"), t.get("abbreviation")) for t in teams)
                try:
                    event = _event(self.venue, ref, league, family, variants,
                                   parse_timestamp(category.get("startsAt")), "startsAt", category)
                except ValueError:
                    notes.append(f"invalid_fixture:{ref}")
                    continue
                if event.sport not in self.strategy.sports:
                    continue
                group = []
                for raw in category["markets"]:
                    market = self._parse(event, teams, raw)
                    if market is None:
                        notes.append(f"unsupported_market:{raw['id']}")
                    else:
                        group.append(market)
                winners = [m for m in group if m.market_type.startswith("moneyline")]
                if (len(winners) != (3 if family == "soccer" else 1) or
                        family == "soccer" and {m.parameters["side"] for m in winners} != {"home", "draw", "away"}):
                    notes.append(f"unresolved_moneyline:{ref}")
                    continue
                events.append(event)
                markets.extend(group)
            cursor = page.get("cursor")
            if not cursor:
                break
            if not isinstance(cursor, str) or cursor in seen:
                raise ValueError("invalid predict.fun cursor")
            seen.add(cursor)
            params["after"] = cursor
        return CatalogSnapshot(self.venue, tuple(events), tuple(markets), diagnostics=tuple(notes), requests=len(seen)+1)

    @staticmethod
    def _parse(event, teams, raw):
        kind = {"SPORTS_MONEYLINE": "moneyline", "SPORTS_SPREADS": "spread",
                "SPORTS_TOTALS": "total"}.get(raw.get("marketType"))
        if not kind or raw.get("tradingStatus") != "OPEN" or type(raw.get("id")) is not int:
            return None
        outcomes = raw.get("outcomes") or []
        labels = {o["indexSet"]: o["name"] for o in outcomes}
        if len(outcomes) != 2 or set(labels) != {1, 2}:
            return None
        sports = (raw.get("variantDetails") or {}).get("sports") or {}
        parameters = {}
        if kind != "moneyline":
            line = half_point_line(sports.get("line"))
            if line is None:
                return None
            parameters["line"] = line
        if event.sport == "soccer" and kind == "moneyline":
            if (labels[1], labels[2]) != ("Yes", "No"):
                return None
            team = sports.get("team")
            if team is None and raw.get("title") == "Draw":
                parameters["side"] = "draw"
            else:
                matches = [i for i, t in enumerate(teams) if team and t.get("id") is not None and t["id"] == team.get("id")]
                if len(matches) != 1:
                    return None
                parameters["side"] = ("home", "away")[matches[0]]
        elif kind != "total":
            codes = [str(t.get("abbreviation") or "").casefold() for t in teams]
            if len(set(codes)) != 2 or set(codes) != {labels[1].casefold(), labels[2].casefold()}:
                return None
            parameters["side"] = ("home", "away")[codes.index(labels[1].casefold())]
        return _market(event, raw, raw["id"], (str(raw["id"]),), (labels[1], labels[2]), kind, parameters)
