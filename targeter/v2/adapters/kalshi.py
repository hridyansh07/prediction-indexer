from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Mapping, Sequence

from targeter.v2.continuity import TerminalProbe, TerminalState
from targeter.v2.models import (
    ActivationEvidence,
    CanonicalEvent,
    CanonicalMarket,
    CatalogSnapshot,
    ClassificationEvidence,
    TargeterDiagnostic,
    canonical_participant,
    finite_number,
    parse_timestamp,
    stable_id,
)
from targeter.v2.parsing import esports, leagues, products, text
from targeter.v2.registry import ClassDefinition, GameFamily, LeagueFamily, MarketClassRegistry
from .common import (
    JsonClient,
    _activation_evidence_sorted,
    _classify_market_by_family,
    _data,
    _game_evidence,
    _iso,
    _json_list,
    _participants_usable,
    _rules_hash,
    _structured_activation,
)

KALSHI_API = "https://external-api.kalshi.com/trade-api/v2"
_SUB_TITLE_PAIR = re.compile(r"^\s*([A-Z0-9]+)\s+vs\s+([A-Z0-9]+)\s*\(")
_SPREAD_SUFFIX = re.compile(r"^([A-Z]+)\d+$")
_TITLE_PRODUCT_SUFFIX = re.compile(r"\s*:\s*[^:]*$")
_MILESTONE_PAGES = 20
_TARGETS_PER_REQUEST = 50


def _kalshi_game_family(
    registry: MarketClassRegistry,
    series: Mapping[str, Any],
) -> tuple[GameFamily | None, ClassificationEvidence | None]:
    tags = {text.normalize_label(item) for item in (series.get("tags") or [])}
    if "esports" not in tags:
        return None, None
    ticker = str(series.get("ticker") or "").strip()
    for family in registry.strategy.game_families:
        if not family.venue_products.get("kalshi"):
            continue
        for mapping in family.venue_products.get("kalshi", ()):
            if mapping.field == "series_ticker" and mapping.values and ticker in mapping.values:
                return family, _game_evidence(family, "kalshi", "series_ticker", ticker)
    return None, None


def _kalshi_rule_activation(
    markets: list[Mapping[str, Any]],
) -> tuple[ActivationEvidence | None, tuple[str, ...]]:
    instants: list[datetime] = []
    for market in markets:
        rules = "\n\n".join(
            str(value or "")
            for value in (market.get("rules_primary"), market.get("rules_secondary"))
            if value
        )
        instant = esports.parse_kalshi_originally_scheduled(rules)
        if instant is not None:
            instants.append(instant)
    unique = tuple(sorted(set(instants)))
    if len(unique) != 1:
        return None, tuple(_iso(item) or "" for item in unique)
    return (
        ActivationEvidence(
            instant=unique[0],
            source_kind="rule_template",
            source_field="nested_market_rules",
            primary=False,
            parser_id="kalshi_esports_originally_scheduled_v1",
        ),
        (),
    )


def _kalshi_traded_usd(raw: Mapping[str, Any]) -> float | None:
    """Estimate the dollars that changed hands on one Kalshi market.

    Kalshi reports volume as a contract count (``volume_fp``) and does not
    publish a dollar volume; ``notional_value_dollars`` is a constant 1.0
    describing the $1 settlement value of a single contract, not a traded
    total.  A contract trades between $0 and $1, so contracts multiplied by
    price is the quantity comparable to Polymarket's USD ``volumeNum``.

    ``last_price_dollars`` stands in for the average trade price, which the
    catalogue does not expose.  That under-states a market whose price has
    since fallen, which is the safe direction for a minimum-volume gate.
    """
    contracts = finite_number(raw.get("volume_fp"))
    price = finite_number(raw.get("last_price_dollars"))
    if contracts is None or price is None or contracts < 0 or price < 0:
        return None
    return round(contracts * price, 6)


@dataclass
class KalshiSportsAdapter:
    registry: MarketClassRegistry
    max_series: int | None = None
    max_pages: int | None = None

    venue: str = "kalshi"

    def probe_terminal(
        self, client: JsonClient, market_ids: tuple[str, ...]
    ) -> dict[str, TerminalProbe]:
        if not market_ids:
            return {}
        unknown = {
            market_id: TerminalProbe(TerminalState.UNKNOWN, "terminal_probe_failed")
            for market_id in market_ids
        }
        try:
            payload = _data(
                client.get_json(
                    KALSHI_API,
                    "/markets",
                    params={"tickers": ",".join(sorted(market_ids)), "limit": len(market_ids)},
                )
            )
        except Exception:  # noqa: BLE001 - uncertainty must retain capture
            return unknown
        if not isinstance(payload, dict) or not isinstance(payload.get("markets"), list):
            return unknown
        result = dict(unknown)
        for raw in payload["markets"]:
            if not isinstance(raw, dict):
                continue
            ticker = str(raw.get("ticker") or "")
            if ticker not in result:
                continue
            status = str(raw.get("status") or "").casefold()
            close_time = parse_timestamp(raw.get("close_time"))
            expiration_time = parse_timestamp(raw.get("expiration_time"))
            if status == "finalized":
                result[ticker] = TerminalProbe(TerminalState.TERMINAL, "status_finalized")
            elif close_time is not None and expiration_time is not None and close_time < expiration_time:
                result[ticker] = TerminalProbe(
                    TerminalState.TERMINAL,
                    "close_before_expiration",
                )
            elif status in {"active", "open"} and (
                close_time is None
                or expiration_time is None
                or close_time == expiration_time
            ):
                result[ticker] = TerminalProbe(TerminalState.OPEN, "status_open")
            else:
                result[ticker] = TerminalProbe(
                    TerminalState.UNKNOWN,
                    "terminal_shape_ambiguous",
                )
        return result

    def discover(self, client: JsonClient, *, now: datetime) -> CatalogSnapshot:
        requests_before = getattr(client, "network_requests", 0) + getattr(client, "cache_hits", 0)
        payload = _data(client.get_json(KALSHI_API, "/series", params={"category": "Sports", "limit": 1000}))
        raw_series = payload.get("series", []) if isinstance(payload, dict) else []
        # Series read event by event: a game family for esports, none for soccer.
        candidates: list[
            tuple[dict[str, Any], GameFamily | None, ClassificationEvidence | None]
        ] = []
        league_tickers: dict[str, LeagueFamily] = {
            value: league
            for league in self.registry.strategy.league_families
            for mapping in league.venue_products.get(self.venue, ())
            for value in (mapping.values or ())
        }
        league_series: dict[str, LeagueFamily] = {}
        for series in raw_series:
            if not isinstance(series, dict) or str(series.get("category") or "").casefold() != "sports":
                continue
            ticker = str(series.get("ticker") or "").strip()
            if ticker in league_tickers:
                league_series[ticker] = league_tickers[ticker]
                continue
            family, evidence = _kalshi_game_family(self.registry, series)
            sport = family.sport if family else text.sport_from_labels(
                series.get("tags"), series.get("title")
            )
            if sport not in self.registry.strategy.sports:
                continue
            if (family is not None or sport == "soccer") and ticker:
                candidates.append((series, family, evidence))
        candidates.sort(key=lambda item: str(item[0].get("ticker")))

        complete = True
        diagnostics: list[str] = []
        classification_diagnostics: list[TargeterDiagnostic] = []
        if self.max_series is not None and len(candidates) > self.max_series:
            complete = False
            diagnostics.append(
                f"probe limited Kalshi series from {len(candidates)} to {self.max_series}"
            )
            candidates = candidates[: self.max_series]
        definitions = {
            str(series["ticker"]): (series, family, evidence)
            for series, family, evidence in candidates
        }

        minimum_close = int((now - timedelta(seconds=self.registry.strategy.post_start_retention_seconds)).timestamp())
        maximum_close = int((now + timedelta(seconds=self.registry.strategy.discovery_horizon_seconds)).timestamp())
        events: list[CanonicalEvent] = []
        markets: list[CanonicalMarket] = []
        milestones: dict[str, tuple[Mapping[str, Any], ...]] = {}
        if league_series or any(family is None for _series, family, _evidence in candidates):
            milestones, milestones_complete = self._milestones(
                client, datetime.fromtimestamp(minimum_close, tz=now.tzinfo)
            )
            if not milestones_complete:
                complete = False
                diagnostics.append(
                    f"Kalshi milestones exceeded {_MILESTONE_PAGES} pages; league and soccer events may be missing"
                )
        soccer_events: list[tuple[Mapping[str, Any], Mapping[str, Any]]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        pages = 0
        while True:
            params: dict[str, Any] = {
                "status": "open",
                "limit": 200,
                "with_nested_markets": True,
                "min_close_ts": minimum_close,
            }
            if cursor:
                params["cursor"] = cursor
            page = _data(client.get_json(KALSHI_API, "/events", params=params))
            if not isinstance(page, dict) or not isinstance(page.get("events", []), list):
                raise ValueError("Kalshi events response is malformed")
            for raw_event in page.get("events", []):
                if not isinstance(raw_event, dict):
                    continue
                league = league_series.get(str(raw_event.get("series_ticker") or ""))
                if league is not None:
                    league_result = self._league_event(
                        raw_event,
                        league,
                        milestones,
                        minimum_close=minimum_close,
                        maximum_close=maximum_close,
                    )
                    if isinstance(league_result, TargeterDiagnostic):
                        classification_diagnostics.append(league_result)
                    elif league_result is not None:
                        events.append(league_result[0])
                        markets.extend(league_result[1])
                    continue
                matched = definitions.get(str(raw_event.get("series_ticker") or ""))
                if matched is None:
                    continue
                series, family, evidence = matched
                if family is None:
                    soccer_events.append((series, raw_event))
                    continue
                raw_markets = [item for item in raw_event.get("markets", []) if isinstance(item, dict)]
                event_id = str(raw_event.get("event_ticker") or "")
                source_ref = f"/events/{event_id}" if event_id else "/events"
                activation_evidence: list[ActivationEvidence] = []
                activation, structured, activation_conflicts = _structured_activation(
                    (
                        ("strike_date", (raw_event.get("strike_date"),)),
                        (
                            "occurrence_datetime",
                            tuple(
                                market.get("occurrence_datetime")
                                for market in raw_markets
                            ),
                        ),
                        (
                            "expected_expiration_time",
                            tuple(
                                market.get("expected_expiration_time")
                                for market in raw_markets
                            ),
                        ),
                        (
                            "close_time",
                            tuple(market.get("close_time") for market in raw_markets),
                        ),
                    )
                )
                if structured is not None:
                    activation_evidence.append(structured)
                for conflict in activation_conflicts:
                    classification_diagnostics.append(
                        TargeterDiagnostic(
                            "intra_event_activation_conflict",
                            self.venue,
                            source_ref,
                            "warning",
                            False,
                            conflict,
                        )
                    )
                rule_evidence, conflicting_rule_times = _kalshi_rule_activation(
                    raw_markets
                )
                if rule_evidence is not None:
                    activation_evidence.append(rule_evidence)
                if len(conflicting_rule_times) > 1:
                    classification_diagnostics.append(
                        TargeterDiagnostic(
                            "conflicting_rule_times",
                            self.venue,
                            source_ref,
                            "warning",
                            False,
                            {"instants": list(conflicting_rule_times)},
                        )
                    )
                if activation is None and rule_evidence is not None:
                    activation = rule_evidence.instant
                if (
                    activation is None
                    or activation.timestamp() < minimum_close
                    or activation.timestamp() > maximum_close
                ):
                    continue
                title = str(raw_event.get("title") or "")

                observed_formats = esports.parse_best_of_values(
                    title, raw_event.get("sub_title")
                )
                if len(observed_formats) > 1:
                    classification_diagnostics.append(
                        TargeterDiagnostic(
                            "intra_event_format_conflict", self.venue,
                            source_ref, "warning", False,
                            {"format_observed": list(observed_formats)},
                        )
                    )
                    continue
                participants = esports.parse_participants(title, family.venue_game_aliases[self.venue])

                if not _participants_usable(participants) or not event_id:
                    classification_diagnostics.append(
                        TargeterDiagnostic(
                            "participant_parse_failed",
                            self.venue,
                            source_ref,
                            "warning",
                            False,
                            {"title": title, "game": family.id},
                        )
                    )
                    continue

                game_evidence = (evidence,) if evidence else ()

                event = CanonicalEvent(
                    venue=self.venue,
                    venue_event_id=event_id,
                    sport=family.sport,
                    league=text.league_from_labels(
                        [*(series.get("tags") or []), (raw_event.get("product_metadata") or {}).get("competition")]
                    ),
                    title=title,
                    participants=participants,
                    activation_at=activation,
                    status="open",
                    source_ref=f"/events/{event_id}",
                    format=str(
                        esports.parse_best_of(title, raw_event.get("sub_title")) or ""
                    ) or None,
                    fragment_type="group",
                    game=family.id,
                    topology=family.topology,
                    game_evidence=game_evidence,
                    activation_evidence=_activation_evidence_sorted(
                        activation_evidence
                    ),
                    raw=raw_event,
                )
                event_markets = [
                    self._market(event, raw_market, family, raw_event)
                    for raw_market in raw_markets
                ]
                event_markets = [market for market in event_markets if market is not None]
                if event_markets:
                    events.append(event)
                    markets.extend(event_markets)
            pages += 1
            next_cursor = str(page.get("cursor") or "")
            if not next_cursor:
                break
            if next_cursor in seen_cursors:
                raise ValueError("Kalshi repeated cursor")
            if self.max_pages is not None and pages >= self.max_pages:
                complete = False
                diagnostics.append(f"probe stopped Kalshi after {pages} event pages")
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor

        for soccer_result in self._soccer_events(
            client,
            soccer_events,
            milestones,
            minimum_close=minimum_close,
            maximum_close=maximum_close,
        ):
            if isinstance(soccer_result, TargeterDiagnostic):
                classification_diagnostics.append(soccer_result)
            else:
                events.append(soccer_result[0])
                markets.extend(soccer_result[1])

        requests_after = getattr(client, "network_requests", 0) + getattr(client, "cache_hits", 0)
        return CatalogSnapshot(
            self.venue,
            tuple(sorted(events, key=lambda item: item.venue_event_id)),
            tuple(sorted(markets, key=lambda item: item.target_id)),
            complete=complete,
            diagnostics=tuple(diagnostics),
            classification_diagnostics=tuple(classification_diagnostics),
            requests=requests_after - requests_before,
        )

    def _milestones(
        self, client: JsonClient, minimum_start: datetime
    ) -> tuple[dict[str, tuple[Mapping[str, Any], ...]], bool]:
        """Index Sports milestones by every event ticker they name.

        A milestone is Kalshi's structured record of one game: its scheduled
        ``start_date``, its ``details.league``, and the event tickers it
        covers. The events catalogue only carries an expected expiration,
        which is not a start time, so league and soccer events take activation
        from here.
        """
        index: dict[str, list[Mapping[str, Any]]] = {}
        cursor: str | None = None
        seen: set[str] = set()
        for _page in range(_MILESTONE_PAGES):
            params: dict[str, Any] = {
                "category": "Sports",
                "minimum_start_date": _iso(minimum_start),
                "limit": 500,
            }
            if cursor:
                params["cursor"] = cursor
            payload = _data(client.get_json(KALSHI_API, "/milestones", params=params))
            if not isinstance(payload, dict) or not isinstance(payload.get("milestones", []), list):
                raise ValueError("Kalshi milestones response is malformed")
            for milestone in payload.get("milestones", []):
                if not isinstance(milestone, dict) or not milestone.get("id"):
                    continue
                details = milestone.get("details") if isinstance(milestone.get("details"), dict) else {}
                tickers = {
                    str(item)
                    for key in ("primary_event_tickers", "related_event_tickers")
                    for item in (milestone.get(key) or [])
                    if item
                }
                if details.get("main_game_event_ticker"):
                    tickers.add(str(details["main_game_event_ticker"]))
                for ticker in tickers:
                    index.setdefault(ticker, []).append(milestone)
            cursor = str(payload.get("cursor") or "")
            if not cursor:
                return {key: tuple(value) for key, value in index.items()}, True
            if cursor in seen:
                raise ValueError("Kalshi repeated milestones cursor")
            seen.add(cursor)
        return {key: tuple(value) for key, value in index.items()}, False

    def _soccer_events(
        self,
        client: JsonClient,
        listed: Sequence[tuple[Mapping[str, Any], Mapping[str, Any]]],
        milestones: Mapping[str, tuple[Mapping[str, Any], ...]],
        *,
        minimum_close: int,
        maximum_close: int,
    ) -> list[tuple[CanonicalEvent, list[CanonicalMarket]] | TargeterDiagnostic]:
        """Read soccer fixtures from Kalshi's own records of the match.

        ``occurrence_datetime`` repeats the expected expiration, hours after
        kickoff, and titles shorten team names other venues spell out. So a
        fixture takes its kickoff and team ids from its one milestone, its
        names from those teams' structured targets, and its product from the
        event's ``competition_scope``. A fixture any of these leave open is
        reported, never guessed.
        """
        def diagnostic(raw_event: Mapping[str, Any], code: str, **details: object) -> TargeterDiagnostic:
            return TargeterDiagnostic(
                code, self.venue, f"/events/{raw_event['event_ticker']}", "warning", False, details
            )

        results: list[tuple[CanonicalEvent, list[CanonicalMarket]] | TargeterDiagnostic] = []
        fixtures = []
        for series, raw_event in listed:
            event_id = str(raw_event.get("event_ticker") or "")
            if not event_id:
                continue
            product = raw_event.get("product_metadata") or {}
            candidates = {str(item["id"]): item for item in milestones.get(event_id, ())}
            definition = self.registry.classify(
                self.venue, "soccer", {"competition_scope": product.get("competition_scope")}
            )
            if definition is None:
                # Futures and unsupported products are ordinary; a listed
                # match that names no product is a shape change.
                if candidates and not product.get("competition_scope"):
                    results.append(diagnostic(raw_event, "soccer_competition_scope_missing"))
                continue
            if len(candidates) != 1:
                results.append(
                    diagnostic(
                        raw_event,
                        "soccer_milestone_missing" if not candidates else "soccer_milestone_ambiguous",
                        milestone_ids=sorted(candidates),
                    )
                )
                continue
            (milestone,) = candidates.values()
            kickoff = parse_timestamp(milestone.get("start_date"))
            if kickoff is None:
                results.append(diagnostic(raw_event, "soccer_milestone_without_start"))
            elif minimum_close <= kickoff.timestamp() <= maximum_close:
                details = milestone.get("details") or {}
                sides = {
                    str(details.get(field) or ""): side
                    for field, side in (("home_team_id", "home"), ("away_team_id", "away"), ("tie_id", "draw"))
                }
                fixtures.append((series, raw_event, definition, kickoff, sides))

        teams = self._soccer_teams(
            client,
            {
                identifier
                for *_fixture, sides in fixtures
                for identifier, side in sides.items()
                if identifier and side != "draw"
            },
        )
        for series, raw_event, definition, kickoff, sides in fixtures:
            by_side = {side: teams.get(identifier) for identifier, side in sides.items()}
            home, away = by_side.get("home"), by_side.get("away")
            if home is None or away is None or home[1] != away[1] or not _participants_usable((home[0], away[0])):
                results.append(diagnostic(raw_event, "soccer_team_unresolved", team_ids=sorted(sides)))
                continue
            event_id = str(raw_event["event_ticker"])
            event = CanonicalEvent(
                venue=self.venue,
                venue_event_id=event_id,
                sport="soccer",
                league=text.league_from_labels(
                    [*(series.get("tags") or []), raw_event["product_metadata"].get("competition")]
                ),
                title=str(raw_event.get("title") or ""),
                participants=(home[0], away[0]),
                activation_at=kickoff,
                status="open",
                source_ref=f"/events/{event_id}",
                fragment_type=definition.id,
                activation_evidence=(
                    ActivationEvidence(
                        instant=kickoff,
                        source_kind="structured",
                        source_field="milestone.start_date",
                        primary=True,
                    ),
                ),
                raw=raw_event,
            )
            event_markets = [
                market
                for raw_market in raw_event.get("markets", [])
                if isinstance(raw_market, dict)
                for market in (self._soccer_market(event, raw_market, definition, sides),)
                if market is not None
            ]
            if definition.market_type == "moneyline_3way" and sorted(
                market.parameters["side"] for market in event_markets
            ) != ["away", "draw", "home"]:
                # "Game" also labels two-way contracts on advancing from a tie.
                results.append(diagnostic(raw_event, "soccer_moneyline_not_three_way"))
            elif event_markets:
                results.append((event, event_markets))
        return results

    def _soccer_teams(
        self, client: JsonClient, identifiers: set[str]
    ) -> dict[str, tuple[str, str]]:
        """Each team's official name and gender, by structured target id.

        Kalshi lists women's teams under the club's name and marks them only in
        ``gender``, so the marker other venues print is put into the name.
        """
        teams: dict[str, tuple[str, str]] = {}
        ordered = sorted(identifiers)
        for start in range(0, len(ordered), _TARGETS_PER_REQUEST):
            chunk = ordered[start : start + _TARGETS_PER_REQUEST]
            payload = _data(
                client.get_json(
                    KALSHI_API, "/structured_targets", params={"ids": chunk, "page_size": len(chunk)}
                )
            )
            if not isinstance(payload, dict) or not isinstance(payload.get("structured_targets"), list):
                raise ValueError("Kalshi structured targets response is malformed")
            for target in payload["structured_targets"]:
                if not isinstance(target, dict):
                    continue
                name = str(target.get("name") or "").strip()
                gender = str((target.get("details") or {}).get("gender") or "")
                if not name or gender not in {"male", "female"}:
                    continue
                if gender == "female" and "women" not in canonical_participant(name).split():
                    name = f"{name} Women"
                teams[str(target.get("id"))] = (name, gender)
        return teams

    def _soccer_market(
        self,
        event: CanonicalEvent,
        raw: Mapping[str, Any],
        definition: ClassDefinition,
        sides: Mapping[str, str],
    ) -> CanonicalMarket | None:
        """Read one soccer contract from its structured strike, or drop it.

        Label text is not enough: "Leeds wins 1-0" names the winner's goals
        first whichever side is home, and club names carry digits.
        """
        if not raw.get("ticker"):
            return None
        strike = raw.get("custom_strike") or {}
        side = sides.get(str(strike.get("soccer_team") or ""))
        line = leagues.half_point_line(raw.get("floor_strike")) if raw.get("strike_type") == "greater" else None
        parameters: dict[str, Any]
        if definition.market_type == "moneyline_3way" and side is not None:
            parameters = {"side": side}
        elif definition.market_type == "spread" and side in {"home", "away"} and line is not None:
            # "Wins by more than 1.5" is the team at a -1.5 handicap.
            parameters = {"line": -line, "line_style": "handicap", "side": side}
        elif definition.market_type == "total_goals" and line is not None:
            parameters = {"line": line, "direction": "over"}
        elif definition.market_type == "both_teams_to_score" and (
            str(raw.get("yes_sub_title") or "").casefold() == "both teams to score"
        ):
            parameters = {}
        elif definition.market_type == "correct_score" and (
            sides.get(str(strike.get("home_team_id"))) == "home"
            and sides.get(str(strike.get("away_team_id"))) == "away"
            and str(strike.get("home_score")).isdecimal()
            and str(strike.get("away_score")).isdecimal()
        ):
            parameters = {
                "home_goals": int(strike["home_score"]),
                "away_goals": int(strike["away_score"]),
            }
        else:
            return None
        return self._contract(event, raw, definition, parameters)

    def _league_event(
        self,
        raw_event: Mapping[str, Any],
        league: LeagueFamily,
        milestones: Mapping[str, tuple[Mapping[str, Any], ...]],
        *,
        minimum_close: int,
        maximum_close: int,
    ) -> tuple[CanonicalEvent, list[CanonicalMarket]] | TargeterDiagnostic | None:
        event_id = str(raw_event.get("event_ticker") or "")
        source_ref = f"/events/{event_id}" if event_id else "/events"

        def diagnostic(code: str, **details: object) -> TargeterDiagnostic:
            return TargeterDiagnostic(
                code, self.venue, source_ref, "warning", False,
                {"league": league.id, **details},
            )

        candidates = {str(item.get("id")): item for item in milestones.get(event_id, ())}
        if len(candidates) != 1:
            return diagnostic(
                "league_milestone_missing" if not candidates else "league_milestone_ambiguous",
                milestone_ids=sorted(candidates),
            )
        milestone = next(iter(candidates.values()))
        details = milestone.get("details") if isinstance(milestone.get("details"), dict) else {}
        if str(details.get("league") or "") not in league.kalshi_milestone_leagues:
            return diagnostic("league_milestone_mismatch", milestone_league=str(details.get("league") or ""))
        activation = parse_timestamp(milestone.get("start_date"))
        if activation is None:
            return diagnostic("league_milestone_without_start")
        if not minimum_close <= activation.timestamp() <= maximum_close:
            return None

        title = str(raw_event.get("title") or "")
        names = _TITLE_PRODUCT_SUFFIX.sub("", title) if ":" in title else title
        pieces = re.split(r"\s+vs\.?\s+", names.strip())
        abbreviations = _SUB_TITLE_PAIR.match(str(raw_event.get("sub_title") or ""))
        if len(pieces) != 2 or abbreviations is None or not all(piece.strip() for piece in pieces):
            return diagnostic("participant_parse_failed", title=title, sub_title=str(raw_event.get("sub_title") or ""))
        participants = (pieces[0].strip(), pieces[1].strip())
        if not _participants_usable(participants):
            return diagnostic("participant_parse_failed", title=title)
        codes = (abbreviations.group(1), abbreviations.group(2))
        variants = [[participants[0], codes[0]], [participants[1], codes[1]]]
        # "POR Trail Blazers at CHA Hornets": a milestone side that leads
        # with one participant's own code also names that team's nickname.
        for side in re.split(r"\s+at\s+", str(milestone.get("title") or "")):
            words = side.split()
            if len(words) > 1 and words[0] in codes and codes[0] != codes[1]:
                variants[codes.index(words[0])].append(" ".join(words[1:]))
        definition_id = next(
            (
                mapping.canonical_class
                for mapping in league.venue_products.get(self.venue, ())
                if str(raw_event.get("series_ticker") or "") in (mapping.values or ())
            ),
            None,
        )
        if definition_id is None:
            return None
        definition = self.registry.definition(definition_id)
        event = CanonicalEvent(
            venue=self.venue,
            venue_event_id=event_id,
            sport=league.sport,
            league=league.id,
            title=title,
            participants=participants,
            activation_at=activation,
            status="open",
            source_ref=source_ref,
            fragment_type=definition.id,
            activation_evidence=(
                ActivationEvidence(
                    instant=activation,
                    source_kind="structured",
                    source_field="milestone.start_date",
                    primary=True,
                ),
            ),
            league_family=league.id,
            participant_variants=tuple(leagues.unique_names(*item) for item in variants),
            ties_possible=league.ties_possible,
            raw=raw_event,
        )
        event_markets = []
        for raw_market in raw_event.get("markets", []):
            if not isinstance(raw_market, dict):
                continue
            market = self._league_market(event, raw_market, definition, codes)
            if market is not None:
                event_markets.append(market)
        if not event_markets:
            return None
        return event, event_markets

    def _league_market(
        self,
        event: CanonicalEvent,
        raw: Mapping[str, Any],
        definition: ClassDefinition,
        codes: tuple[str, str],
    ) -> CanonicalMarket | None:
        """Read one Kalshi points contract as a single structured claim.

        A side comes from the ticker's own team code and must agree with the
        affirmative subtitle; a line comes from ``floor_strike`` with
        ``strike_type`` ``greater`` and must be a half point. Anything else is
        not a market this class understands, so it is dropped rather than
        guessed.
        """
        ticker = str(raw.get("ticker") or "")
        suffix = ticker.rsplit("-", 1)[-1] if "-" in ticker else ""
        label = str(raw.get("yes_sub_title") or "")
        claim: dict[str, Any]
        if definition.market_type == "moneyline_2way":
            if suffix not in codes or codes[0] == codes[1]:
                return None
            side = codes.index(suffix)
            if leagues.name_tokens(label) != leagues.name_tokens(event.participants[side]):
                return None
            claim = {"token": 0, "kind": "win", "side": side}
        elif definition.market_type == "point_spread":
            match = _SPREAD_SUFFIX.match(suffix)
            line = leagues.half_point_line(raw.get("floor_strike"))
            if (
                match is None
                or match.group(1) not in codes
                or codes[0] == codes[1]
                or line is None
                or line <= 0
                or str(raw.get("strike_type") or "") != "greater"
            ):
                return None
            side = codes.index(match.group(1))
            if not leagues.names_agree(label, event.participants[side]):
                return None
            claim = {"token": 0, "kind": "cover", "side": side, "handicap": -line}
        elif definition.market_type == "total_points":
            line = leagues.half_point_line(raw.get("floor_strike"))
            if line is None or line <= 0 or str(raw.get("strike_type") or "") != "greater":
                return None
            claim = {"token": 0, "kind": "over", "line": line}
        else:
            return None
        return self._contract(event, raw, definition, {"claims": [claim]})

    def _contract(
        self,
        event: CanonicalEvent,
        raw: Mapping[str, Any],
        definition: ClassDefinition,
        parameters: Mapping[str, Any],
    ) -> CanonicalMarket:
        """One binary YES contract whose claim was read from structured fields."""
        ticker = str(raw["ticker"])
        label = str(raw.get("yes_sub_title") or "")
        rules = "\n\n".join(
            part for part in (str(raw.get("rules_primary") or "").strip(), str(raw.get("rules_secondary") or "").strip()) if part
        ) or None
        return CanonicalMarket(
            venue=self.venue,
            venue_market_id=ticker,
            venue_event_id=event.venue_event_id,
            canonical_class=definition.id,
            market_type=definition.market_type,
            scope=definition.scope,
            title=str(raw.get("title") or ticker),
            parameters=parameters,
            subscription_ids=(ticker,),
            outcome_labels=(label or "Yes",),
            status=str(raw.get("status") or "open").casefold(),
            accepting_orders=str(raw.get("status") or "active").casefold() in {"active", "open"},
            rules_text=rules,
            rules_hash=_rules_hash(rules),
            created_at=parse_timestamp(raw.get("created_time")),
            volume_24h=finite_number(raw.get("volume_24h_fp")),
            volume_total=finite_number(raw.get("volume_fp")),
            volume_total_usd=_kalshi_traded_usd(raw),
            liquidity=None,
            source_ref=f"/markets/{ticker}",
            raw=raw,
        )

    def _market(
        self,
        event: CanonicalEvent,
        raw: Mapping[str, Any],
        family: GameFamily,
        parent_raw: Mapping[str, Any],
    ) -> CanonicalMarket | None:
        ticker = str(raw.get("ticker") or "")
        if not ticker:
            return None
        rules = "\n\n".join(
            part for part in (str(raw.get("rules_primary") or "").strip(), str(raw.get("rules_secondary") or "").strip()) if part
        ) or None
        labels = tuple(
            str(value) for value in (raw.get("yes_sub_title"), raw.get("no_sub_title")) if value
        ) or ("Yes", "No")
        title = str(raw.get("title") or raw.get("subtitle") or ticker)
        canonical_class, classification_evidence = _classify_market_by_family(
            self.venue, family, raw, parent_raw
        )
        if not canonical_class:
            return None
        # ``definition`` raises on an unknown class, matching the other
        # venues. The registry validates every configured mapping at
        # load, so a miss here is a strategy bug, not a vendor quirk.
        definition = self.registry.definition(canonical_class)
        market_type = definition.market_type

        parameters = products.market_parameters(
            market_type,
            title=title,
            participants=event.participants,
            outcome_labels=labels,
            raw=raw,
        )
        if market_type == "map_winner" and "map_index" not in parameters:
            event_parameters = products.market_parameters(
                market_type,
                title=event.title,
                participants=event.participants,
                outcome_labels=labels,
                raw=raw,
            )
            if isinstance(event_parameters.get("map_index"), int):
                parameters["map_index"] = event_parameters["map_index"]
        if market_type in {"series_moneyline", "map_winner"}:
            affirmative = canonical_participant(
                str(raw.get("yes_sub_title") or raw.get("subtitle") or "")
            )
            participant_keys = [
                canonical_participant(participant) for participant in event.participants
            ]
            exact_hits = [
                index
                for index, participant_key in enumerate(participant_keys)
                if affirmative == participant_key
            ]
            if len(exact_hits) == 1:
                parameters["side"] = "home" if exact_hits[0] == 0 else "away"

        return CanonicalMarket(
            venue=self.venue,
            venue_market_id=ticker,
            venue_event_id=event.venue_event_id,
            canonical_class=canonical_class,
            market_type=market_type,
            scope=definition.scope,
            classification_evidence=classification_evidence,
            title=title,
            parameters=parameters,
            subscription_ids=(ticker,),
            outcome_labels=labels,
            status=str(raw.get("status") or "open").casefold(),
            accepting_orders=str(raw.get("status") or "active").casefold() in {"active", "open"},
            rules_text=rules,
            rules_hash=_rules_hash(rules),
            created_at=parse_timestamp(raw.get("created_time")),
            volume_24h=finite_number(raw.get("volume_24h_fp")),
            volume_total=finite_number(raw.get("volume_fp")),
            volume_total_usd=_kalshi_traded_usd(raw),
            # Kalshi publishes no order-book depth on this endpoint:
            # ``liquidity_dollars`` is a constant 0.0 for every market, so
            # reading it only pretends to measure something. Leave it absent
            # rather than feed a constant into activity scoring.
            liquidity=None,
            source_ref=f"/markets/{ticker}",
            raw=raw,
        )
