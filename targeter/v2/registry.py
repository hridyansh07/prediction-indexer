"""Strict strategy and reusable venue-product registry loading."""

from __future__ import annotations

import hashlib
import json
import math
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from targeter.v2.models import ALL_VENUES, SIDE_VENUES, canonical_participant


class StrategyError(ValueError):
    pass


# Key sets the loader accepts, shared with tests/test_targeter_v2_selection_config.py
# so configs/targeter_v2.schema.json can be checked against them.
TOP_LEVEL_KEYS = frozenset({
    "version", "note", "sports", "selection", "scope", "ranking", "target_budgets",
})
# The venue-catalogue mapping is static data shipped with Targeter
# (targeter/v2/catalogue.json), not part of any strategy file.
CATALOGUE_KEYS = frozenset({
    "version", "note", "sports", "polymarket_tags", "limitless_category_ids",
    "participant_aliases", "known_rule_templates", "market_classes", "game_families",
    "league_families",
})
DEFAULT_CATALOGUE_PATH = Path(__file__).with_name("catalogue.json")
SELECTION_KEYS = frozenset({
    "minimum_venues", "preferred_venues", "discovery_horizon_seconds",
    "pre_event_seconds", "run_interval_seconds", "subscription_guard_seconds",
    "event_time_tolerance_seconds", "minimum_market_age_seconds",
    "minimum_combined_moneyline_volume_usd", "post_start_retention_seconds",
    "terminal_clamp_seconds", "continuity_degraded_after_seconds",
    "continuity_hold_enabled", "maximum_bundles",
    "maximum_markets_per_bundle", "maximum_markets",
})
SCOPE_KEYS = frozenset({"sports", "games", "market_classes"})
RANKING_KEYS = frozenset({"keys", "priorities"})
RANKING_KEY_ITEM_KEYS = frozenset({"key", "order"})
PRIORITIES_KEYS = frozenset({"default", "game", "market_class", "venue_set"})
MARKET_CLASS_KEYS = frozenset({"id", "sport", "market_type", "scope", "venue_patterns"})
GAME_FAMILY_KEYS = frozenset({
    "id", "sport", "topology", "polymarket_game_tags", "venue_game_aliases", "venue_products",
})
PRODUCT_MAPPING_KEYS = frozenset({"field", "values", "patterns", "canonical_class"})
LEAGUE_FAMILY_KEYS = frozenset({
    "id", "sport", "ties_possible", "polymarket_tags", "polymarket_team_leagues",
    "kalshi_milestone_leagues", "venue_products",
})
LEAGUE_FAMILY_VENUE_FIELDS = {"kalshi": "series_ticker", "polymarket": "sports_market_type"}
LEAGUE_MARKET_TYPES = frozenset({"moneyline_2way", "point_spread", "total_points"})
LEAGUE_ANCHOR_TYPE = "moneyline_2way"
RANKING_KEY_NAMES = (
    "venue_coverage", "cross_venue_relationships", "market_class_breadth", "activity",
    "moneyline_volume_usd", "activation_time", "game_priority",
    "market_class_priority_max", "market_class_priority_sum", "venue_set_priority",
)
PRIORITY_RANKING_KEYS = frozenset({
    "game_priority", "market_class_priority_max", "market_class_priority_sum",
    "venue_set_priority",
})
_PRIORITY_VENUES = ("kalshi", "limitless", "polymarket")


@dataclass(frozen=True)
class ClassDefinition:
    id: str
    sport: str
    market_type: str
    scope: str
    venue_patterns: Mapping[str, Mapping[str, tuple[str, ...]]]

    def matches(self, venue: str, fields: Mapping[str, Any]) -> bool:
        patterns = self.venue_patterns.get(venue)
        if not patterns:
            return False
        for field_name, expressions in patterns.items():
            value = fields.get(field_name)
            values = value if isinstance(value, (list, tuple)) else (value,)
            for candidate in values:
                text = str(candidate or "")
                if any(re.search(expression, text, re.IGNORECASE) for expression in expressions):
                    return True
        return False


@dataclass(frozen=True)
class ProductMapping:
    field: str
    values: tuple[str, ...] | None
    patterns: tuple[str, ...] | None
    canonical_class: str


@dataclass(frozen=True)
class GameFamily:
    id: str
    sport: str
    topology: str
    polymarket_game_tags: tuple[str, ...]
    venue_game_aliases: Mapping[str, tuple[str, ...]]
    venue_products: Mapping[str, tuple[ProductMapping, ...]]


@dataclass(frozen=True)
class LeagueFamily:
    """One points-game league whose fixtures are matched by structured evidence.

    A Kalshi series belongs to the league by exact ticker, confirmed by the
    milestone's league label; a Polymarket event belongs by tag, confirmed by
    every team's league. Products map by exact Kalshi series ticker and exact
    Polymarket ``sportsMarketType``.
    """

    id: str
    sport: str
    ties_possible: bool
    polymarket_tags: tuple[str, ...]
    polymarket_team_leagues: tuple[str, ...]
    kalshi_milestone_leagues: tuple[str, ...]
    venue_products: Mapping[str, tuple[ProductMapping, ...]]


@dataclass(frozen=True)
class ScopeConfig:
    """Optional selection scope; `None` for a dimension means unrestricted."""

    sports: frozenset[str] | None = None
    games: frozenset[str] | None = None
    market_classes: frozenset[str] | None = None


@dataclass(frozen=True)
class RankingKey:
    key: str
    order: str


@dataclass(frozen=True)
class Priorities:
    default: int
    game: Mapping[str, int]
    market_class: Mapping[str, int]
    venue_set: Mapping[str, int]


@dataclass(frozen=True)
class RankingConfig:
    keys: tuple[RankingKey, ...]
    priorities: Priorities | None


@dataclass(frozen=True)
class Strategy:
    version: int
    sports: tuple[str, ...]
    minimum_venues: int
    preferred_venues: int
    discovery_horizon_seconds: int
    pre_event_seconds: int
    run_interval_seconds: int
    subscription_guard_seconds: int
    event_time_tolerance_seconds: int
    minimum_market_age_seconds: int
    minimum_combined_moneyline_volume_usd: float
    post_start_retention_seconds: int
    terminal_clamp_seconds: int
    continuity_degraded_after_seconds: int
    continuity_hold_enabled: bool
    maximum_bundles: int
    target_budgets: Mapping[str, int]
    polymarket_tags: tuple[str, ...]
    limitless_category_ids: tuple[int, ...]
    participant_aliases: Mapping[str, str]
    classes: tuple[ClassDefinition, ...]
    game_families: tuple[GameFamily, ...]
    known_rule_templates: frozenset[str]
    source_path: str
    league_families: tuple[LeagueFamily, ...] = ()
    # Selection config V1 (docs/specs/TARGETER_SELECTION_CONFIG_V1.md); None = not configured.
    scope: ScopeConfig | None = None
    maximum_markets_per_bundle: int | None = None
    maximum_markets: int | None = None
    ranking: RankingConfig | None = None
    # The catalogue this strategy was resolved against.
    catalogue_version: int = 0
    catalogue_sha256: str = ""
    catalogue_source: str = ""
    side_catalogue: Mapping[str, Any] | None = None

    @property
    def uses_selection_config(self) -> bool:
        return (
            self.scope is not None
            or self.maximum_markets_per_bundle is not None
            or self.maximum_markets is not None
            or self.ranking is not None
        )

    def market_class_priority(self, canonical_class: str) -> int:
        priorities = self.ranking.priorities if self.ranking else None
        if priorities is None:
            return 0
        return priorities.market_class.get(canonical_class, priorities.default)

    @property
    def selection_lookahead_seconds(self) -> int:
        return self.run_interval_seconds + self.subscription_guard_seconds


class MarketClassRegistry:
    def __init__(self, strategy: Strategy) -> None:
        self.strategy = strategy
        self.by_id = {definition.id: definition for definition in strategy.classes}
        self.family_by_id = {family.id: family for family in strategy.game_families}
        self.league_by_id = {family.id: family for family in strategy.league_families}
        for league in strategy.league_families:
            for mappings in league.venue_products.values():
                for mapping in mappings:
                    if mapping.canonical_class not in self.by_id:
                        raise StrategyError(
                            f"league_family {league.id} references unknown canonical class: "
                            f"{mapping.canonical_class}"
                        )
        # Validate that all canonical_classes referenced in game_families actually exist
        for family in strategy.game_families:
            for venue, mappings in family.venue_products.items():
                for mapping in mappings:
                    if mapping.canonical_class not in self.by_id:
                        raise StrategyError(f"game_family {family.id} references unknown canonical class: {mapping.canonical_class}")

    def classify(self, venue: str, sport: str, fields: Mapping[str, Any]) -> ClassDefinition | None:
        for definition in self.strategy.classes:
            if definition.sport == sport and definition.matches(venue, fields):
                return definition
        return None

    def definition(self, identifier: str) -> ClassDefinition:
        try:
            return self.by_id[identifier]
        except KeyError as error:
            raise StrategyError(f"unknown canonical market class: {identifier}") from error

    def game_family(self, identifier: str) -> GameFamily | None:
        return self.family_by_id.get(identifier)

    def league_family(self, identifier: str) -> LeagueFamily | None:
        return self.league_by_id.get(identifier)


def _positive_integer(document: Mapping[str, Any], key: str) -> int:
    value = document.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise StrategyError(f"{key} must be a positive integer")
    return value


def _positive_number(document: Mapping[str, Any], key: str) -> float:
    value = document.get(key)
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or value <= 0
    ):
        raise StrategyError(f"{key} must be a positive finite number")
    return float(value)


def _normalized_alias(value: str) -> str:
    return re.sub(
        r"\s+",
        " ",
        unicodedata.normalize("NFKC", value).casefold(),
    ).strip()


def _load_game_families(document: Mapping[str, Any], sports: list[str]) -> tuple[GameFamily, ...]:
    raw_families = document.get("game_families", [])
    if not isinstance(raw_families, list):
        raise StrategyError("game_families must be an array")
    
    families: list[GameFamily] = []
    seen: set[str] = set()
    global_aliases: dict[str, str] = {}
    global_game_tags: dict[str, str] = {}

    for index, item in enumerate(raw_families):
        if not isinstance(item, dict):
            raise StrategyError(f"game_family {index} must be an object")
        unknown_family = sorted(set(item) - GAME_FAMILY_KEYS)
        if unknown_family:
            raise StrategyError(
                f"game_family {index} has unknown fields: {', '.join(unknown_family)}"
            )
        
        identifier = item.get("id")
        if not isinstance(identifier, str) or not re.fullmatch(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*", identifier):
            raise StrategyError(f"game_family {index} id must be lower snake case")
        if identifier in seen:
            raise StrategyError(f"duplicate game_family id: {identifier}")
        seen.add(identifier)

        sport = item.get("sport")
        if sport != "esports":
            raise StrategyError(f"game_family {identifier} sport must be 'esports'")
        
        topology = item.get("topology")
        if topology != "best_of_series":
            raise StrategyError(f"game_family {identifier} topology must be 'best_of_series'")

        raw_game_tags = item.get("polymarket_game_tags")
        if not isinstance(raw_game_tags, list) or not raw_game_tags or not all(isinstance(tag, str) for tag in raw_game_tags):
            raise StrategyError(f"game_family {identifier} polymarket_game_tags must be a non-empty string array")
        game_tags = tuple(_normalized_alias(tag) for tag in raw_game_tags)
        if len(set(game_tags)) != len(game_tags) or any(not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", tag) for tag in game_tags):
            raise StrategyError(f"game_family {identifier} has invalid or duplicate polymarket_game_tags")
        for tag in game_tags:
            if tag in global_game_tags:
                raise StrategyError(f"Polymarket game tag {tag!r} collides across game families")
            global_game_tags[tag] = identifier

        raw_aliases = item.get("venue_game_aliases")
        if not isinstance(raw_aliases, dict) or set(raw_aliases) != {
            "kalshi", "polymarket", "limitless"
        }:
            raise StrategyError(f"game_family {identifier} requires venue_game_aliases")
        
        venue_game_aliases: dict[str, tuple[str, ...]] = {}
        for venue, aliases in raw_aliases.items():
            if venue not in ("kalshi", "polymarket", "limitless"):
                raise StrategyError(f"game_family {identifier} aliases contains unknown venue {venue}")
            if not isinstance(aliases, list) or not aliases or not all(isinstance(a, str) for a in aliases):
                raise StrategyError(f"game_family {identifier} venue {venue} aliases must be a non-empty string array")
            
            normalized_aliases = tuple(_normalized_alias(a) for a in aliases)
            if any(not alias for alias in normalized_aliases):
                raise StrategyError(
                    f"game_family {identifier} venue {venue} aliases must remain non-empty"
                )
            if len(set(normalized_aliases)) != len(normalized_aliases):
                raise StrategyError(
                    f"game_family {identifier} venue {venue} has duplicate aliases"
                )
            for a in normalized_aliases:
                if a in global_aliases and global_aliases[a] != identifier:
                    raise StrategyError(f"alias {a!r} collides across game families")
                global_aliases[a] = identifier
            venue_game_aliases[venue] = normalized_aliases

        raw_products = item.get("venue_products")
        if not isinstance(raw_products, dict) or set(raw_products) != {
            "kalshi", "polymarket", "limitless"
        }:
            raise StrategyError(f"game_family {identifier} requires venue_products")

        venue_products: dict[str, tuple[ProductMapping, ...]] = {}
        for venue, products in raw_products.items():
            if venue not in ("kalshi", "polymarket", "limitless"):
                raise StrategyError(f"game_family {identifier} products contains unknown venue {venue}")
            if not isinstance(products, list):
                raise StrategyError(f"game_family {identifier} venue {venue} products must be an array")
            
            mappings: list[ProductMapping] = []
            exact_values: dict[tuple[str, str], str] = {}
            for m_index, mapping in enumerate(products):
                if not isinstance(mapping, dict):
                    raise StrategyError(f"game_family {identifier} product mapping {m_index} must be an object")
                unknown_mapping = sorted(set(mapping) - PRODUCT_MAPPING_KEYS)
                if unknown_mapping:
                    raise StrategyError(
                        f"game_family {identifier} product mapping {m_index} has unknown fields: "
                        + ", ".join(unknown_mapping)
                    )
                
                field = mapping.get("field")
                if not isinstance(field, str) or not field:
                    raise StrategyError(f"game_family {identifier} product mapping {m_index} missing field")
                
                # Check venue-specific field allowlist
                if venue == "kalshi" and field != "series_ticker":
                    raise StrategyError(f"game_family {identifier} kalshi mapping uses unallowed field {field}")
                if venue == "polymarket" and field != "group_title":
                    raise StrategyError(f"game_family {identifier} polymarket mapping uses unallowed field {field}")
                if venue == "limitless" and field != "metadata_market_type":
                    raise StrategyError(f"game_family {identifier} limitless mapping uses unallowed field {field}")

                canonical_class = mapping.get("canonical_class")
                if not isinstance(canonical_class, str) or not canonical_class:
                    raise StrategyError(f"game_family {identifier} product mapping {m_index} missing canonical_class")

                has_values = "values" in mapping
                has_patterns = "patterns" in mapping
                if has_values == has_patterns:
                    raise StrategyError(f"game_family {identifier} product mapping {m_index} must have exactly one of values or patterns")
                
                values: tuple[str, ...] | None = None
                patterns: tuple[str, ...] | None = None

                if has_values:
                    v_list = mapping["values"]
                    if not isinstance(v_list, list) or not v_list or not all(isinstance(v, str) for v in v_list):
                        raise StrategyError(f"game_family {identifier} product mapping {m_index} values must be a non-empty string array")
                    values = tuple(
                        value.strip()
                        if venue == "kalshi"
                        else _normalized_alias(value)
                        for value in v_list
                    )
                    if any(not value for value in values):
                        raise StrategyError(
                            f"game_family {identifier} product mapping {m_index} values must remain non-empty"
                        )
                    if len(set(values)) != len(values):
                        raise StrategyError(f"game_family {identifier} product mapping {m_index} has duplicate values")
                    for value in values:
                        key = (field, value)
                        previous = exact_values.get(key)
                        if previous is not None and previous != canonical_class:
                            raise StrategyError(
                                f"game_family {identifier} venue {venue} value {value!r} maps to multiple classes"
                            )
                        exact_values[key] = canonical_class
                else:
                    p_list = mapping["patterns"]
                    if not isinstance(p_list, list) or not p_list or not all(isinstance(p, str) for p in p_list):
                        raise StrategyError(f"game_family {identifier} product mapping {m_index} patterns must be a non-empty string array")
                    if venue == "polymarket":
                        for p in p_list:
                            if not p.startswith("^") or not p.endswith("$"):
                                raise StrategyError(f"game_family {identifier} polymarket pattern {p!r} must be anchored with ^ and $")
                    for p in p_list:
                        try:
                            re.compile(p)
                        except re.error as e:
                            raise StrategyError(f"game_family {identifier} invalid regex {p!r}: {e}")
                    patterns = tuple(p_list)

                mappings.append(ProductMapping(field, values, patterns, canonical_class))
            venue_products[venue] = tuple(mappings)
            
        if not any(venue_products.values()):
            raise StrategyError(f"game_family {identifier} must enable at least one venue")
        families.append(GameFamily(identifier, sport, topology, game_tags, venue_game_aliases, venue_products))
        
    return tuple(families)

def _load_league_families(
    document: Mapping[str, Any],
    sports: list[str],
    classes: Mapping[str, ClassDefinition],
    game_tags: frozenset[str],
) -> tuple[LeagueFamily, ...]:
    raw_families = document.get("league_families", [])
    if not isinstance(raw_families, list):
        raise StrategyError("league_families must be an array")
    families: list[LeagueFamily] = []
    seen: set[str] = set()
    tag_owner: dict[str, str] = {}
    team_league_owner: dict[str, str] = {}
    milestone_owner: dict[str, str] = {}
    value_owner: dict[tuple[str, str], str] = {}
    for index, item in enumerate(raw_families):
        if not isinstance(item, dict):
            raise StrategyError(f"league_family {index} must be an object")
        unknown = sorted(set(item) - LEAGUE_FAMILY_KEYS)
        if unknown:
            raise StrategyError(f"league_family {index} has unknown fields: {', '.join(unknown)}")
        identifier = item.get("id")
        if not isinstance(identifier, str) or not re.fullmatch(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*", identifier):
            raise StrategyError(f"league_family {index} id must be lower snake case")
        if identifier in seen:
            raise StrategyError(f"duplicate league_family id: {identifier}")
        seen.add(identifier)
        sport = item.get("sport")
        if sport not in sports or sport in {"esports", "soccer"}:
            raise StrategyError(f"league_family {identifier} sport must be a catalogue points sport")
        ties_possible = item.get("ties_possible")
        if not isinstance(ties_possible, bool):
            raise StrategyError(f"league_family {identifier} ties_possible must be a boolean")

        def labels(key: str, *, lower: bool, owner: dict[str, str]) -> tuple[str, ...]:
            raw = item.get(key)
            if not isinstance(raw, list) or not raw or not all(isinstance(v, str) and v.strip() for v in raw):
                raise StrategyError(f"league_family {identifier} {key} must be a non-empty string array")
            values = tuple(_normalized_alias(v) if lower else v.strip() for v in raw)
            if len(set(values)) != len(values):
                raise StrategyError(f"league_family {identifier} {key} has duplicates")
            for value in values:
                if owner.get(value, identifier) != identifier:
                    raise StrategyError(f"league_family {key} value {value!r} collides across leagues")
                owner[value] = identifier
            return values

        polymarket_tags = labels("polymarket_tags", lower=True, owner=tag_owner)
        for tag in polymarket_tags:
            if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", tag) or tag in game_tags:
                raise StrategyError(f"league_family {identifier} has invalid polymarket tag {tag!r}")
        team_leagues = labels("polymarket_team_leagues", lower=True, owner=team_league_owner)
        milestone_leagues = labels("kalshi_milestone_leagues", lower=False, owner=milestone_owner)

        raw_products = item.get("venue_products")
        if not isinstance(raw_products, dict) or set(raw_products) != set(LEAGUE_FAMILY_VENUE_FIELDS):
            raise StrategyError(
                f"league_family {identifier} venue_products must name exactly kalshi and polymarket"
            )
        venue_products: dict[str, tuple[ProductMapping, ...]] = {}
        for venue in sorted(raw_products):
            products = raw_products[venue]
            if not isinstance(products, list) or not products:
                raise StrategyError(f"league_family {identifier} venue {venue} products must be a non-empty array")
            mappings: list[ProductMapping] = []
            anchors = 0
            for m_index, mapping in enumerate(products):
                if not isinstance(mapping, dict) or set(mapping) != {"field", "values", "canonical_class"}:
                    raise StrategyError(
                        f"league_family {identifier} {venue} mapping {m_index} needs exactly "
                        "field, values and canonical_class"
                    )
                if mapping["field"] != LEAGUE_FAMILY_VENUE_FIELDS[venue]:
                    raise StrategyError(
                        f"league_family {identifier} {venue} mapping uses unallowed field {mapping['field']}"
                    )
                definition = classes.get(mapping["canonical_class"])
                if definition is None:
                    raise StrategyError(
                        f"league_family {identifier} references unknown canonical class: "
                        f"{mapping['canonical_class']}"
                    )
                if definition.sport != sport or definition.market_type not in LEAGUE_MARKET_TYPES:
                    raise StrategyError(
                        f"league_family {identifier} class {definition.id} is not a {sport} points class"
                    )
                anchors += definition.market_type == LEAGUE_ANCHOR_TYPE
                raw_values = mapping["values"]
                if not isinstance(raw_values, list) or not raw_values or not all(
                    isinstance(v, str) and v.strip() for v in raw_values
                ):
                    raise StrategyError(
                        f"league_family {identifier} {venue} mapping {m_index} values must be a non-empty string array"
                    )
                values = tuple(v.strip() if venue == "kalshi" else _normalized_alias(v) for v in raw_values)
                if len(set(values)) != len(values):
                    raise StrategyError(f"league_family {identifier} {venue} mapping {m_index} has duplicate values")
                for value in values:
                    key = (venue, value) if venue == "kalshi" else (f"{venue}:{identifier}", value)
                    if key in value_owner:
                        raise StrategyError(
                            f"league_family {identifier} {venue} value {value!r} is mapped twice"
                        )
                    value_owner[key] = definition.id
                mappings.append(ProductMapping(mapping["field"], values, None, definition.id))
            if anchors != 1:
                raise StrategyError(
                    f"league_family {identifier} {venue} needs exactly one moneyline_2way mapping"
                )
            venue_products[venue] = tuple(mappings)
        families.append(
            LeagueFamily(
                identifier, sport, ties_possible, polymarket_tags, team_leagues,
                milestone_leagues, venue_products,
            )
        )
    return tuple(families)


def _optional_positive_integer(document: Mapping[str, Any], key: str) -> int | None:
    if key not in document:
        return None
    return _positive_integer(document, key)


def _unique_string_list(value: Any, name: str) -> tuple[str, ...]:
    if (
        not isinstance(value, list)
        or not value
        or not all(isinstance(item, str) and item for item in value)
    ):
        raise StrategyError(f"{name} must be a non-empty string array")
    if len(set(value)) != len(value):
        raise StrategyError(f"{name} must be unique")
    return tuple(value)


def _load_scope(
    raw: Any,
    sports: list[str],
    classes: list[ClassDefinition],
    game_families: tuple[GameFamily, ...],
) -> ScopeConfig | None:
    if raw is None:
        return None
    if not isinstance(raw, dict) or not raw:
        raise StrategyError("scope must be a non-empty object")
    unknown = sorted(set(raw) - SCOPE_KEYS)
    if unknown:
        raise StrategyError(f"unknown scope fields: {', '.join(unknown)}")
    known = {
        "sports": set(sports),
        "games": {family.id for family in game_families},
        "market_classes": {definition.id for definition in classes},
    }
    resolved: dict[str, frozenset[str]] = {}
    for field_name in ("sports", "games", "market_classes"):
        if field_name not in raw:
            continue
        values = _unique_string_list(raw[field_name], f"scope.{field_name}")
        unlisted = sorted(set(values) - known[field_name])
        if unlisted:
            raise StrategyError(
                f"scope.{field_name} names unknown entries: {', '.join(unlisted)}"
            )
        resolved[field_name] = frozenset(values)
    return ScopeConfig(**resolved)


def _priority_integer(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise StrategyError(f"{name} must be an integer")
    return value


def _load_priorities(
    raw: Any,
    classes: list[ClassDefinition],
    game_families: tuple[GameFamily, ...],
) -> Priorities:
    if not isinstance(raw, dict):
        raise StrategyError("ranking.priorities must be an object")
    unknown = sorted(set(raw) - PRIORITIES_KEYS)
    if unknown:
        raise StrategyError(f"unknown ranking.priorities fields: {', '.join(unknown)}")
    if "default" not in raw:
        raise StrategyError("ranking.priorities.default is required")
    default = _priority_integer(raw["default"], "ranking.priorities.default")
    groups: dict[str, dict[str, int]] = {}
    valid_ids = {
        "game": {family.id for family in game_families},
        "market_class": {definition.id for definition in classes},
    }
    for group in ("game", "market_class", "venue_set"):
        mapping = raw.get(group, {})
        if not isinstance(mapping, dict):
            raise StrategyError(f"ranking.priorities.{group} must be an object")
        resolved: dict[str, int] = {}
        for name, value in mapping.items():
            if group == "venue_set":
                venues = name.split("+")
                if (
                    len(venues) not in (2, 3)
                    or any(venue not in _PRIORITY_VENUES for venue in venues)
                    or venues != sorted(set(venues))
                ):
                    raise StrategyError(
                        f"ranking.priorities.venue_set key {name!r} must be 2 or 3 distinct "
                        "supported venues, sorted and joined by '+'"
                    )
            elif name not in valid_ids[group]:
                raise StrategyError(
                    f"ranking.priorities.{group} names unknown entry: {name}"
                )
            resolved[name] = _priority_integer(value, f"ranking.priorities.{group}.{name}")
        groups[group] = resolved
    return Priorities(default, groups["game"], groups["market_class"], groups["venue_set"])


def _load_ranking(
    raw: Any,
    classes: list[ClassDefinition],
    game_families: tuple[GameFamily, ...],
) -> RankingConfig | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise StrategyError("ranking must be an object")
    unknown = sorted(set(raw) - RANKING_KEYS)
    if unknown:
        raise StrategyError(f"unknown ranking fields: {', '.join(unknown)}")
    raw_keys = raw.get("keys")
    if not isinstance(raw_keys, list) or not raw_keys:
        raise StrategyError("ranking.keys must be a non-empty array")
    keys: list[RankingKey] = []
    for index, item in enumerate(raw_keys):
        if not isinstance(item, dict):
            raise StrategyError(f"ranking.keys[{index}] must be an object")
        unknown_item = sorted(set(item) - RANKING_KEY_ITEM_KEYS)
        if unknown_item:
            raise StrategyError(
                f"ranking.keys[{index}] has unknown fields: {', '.join(unknown_item)}"
            )
        name = item.get("key")
        if not isinstance(name, str) or name not in RANKING_KEY_NAMES:
            raise StrategyError(f"ranking.keys[{index}].key is not a supported ranking key")
        order = item.get("order")
        if order not in ("asc", "desc"):
            raise StrategyError(f"ranking.keys[{index}].order must be 'asc' or 'desc'")
        if any(existing.key == name for existing in keys):
            raise StrategyError(f"ranking.keys repeats {name}")
        keys.append(RankingKey(name, order))
    priorities = (
        _load_priorities(raw["priorities"], classes, game_families)
        if "priorities" in raw
        else None
    )
    if priorities is None and any(item.key in PRIORITY_RANKING_KEYS for item in keys):
        raise StrategyError("ranking uses a priority key but defines no ranking.priorities")
    return RankingConfig(tuple(keys), priorities)


@dataclass(frozen=True)
class Catalogue:
    """Static venue-catalogue mapping: what venues call things, not what to select."""

    version: int
    sha256: str
    source_path: str
    sports: tuple[str, ...]
    polymarket_tags: tuple[str, ...]
    limitless_category_ids: tuple[int, ...]
    participant_aliases: Mapping[str, str]
    classes: tuple[ClassDefinition, ...]
    game_families: tuple[GameFamily, ...]
    known_rule_templates: frozenset[str]
    league_families: tuple[LeagueFamily, ...] = ()


def _read_json_object(path: Path, label: str) -> tuple[dict[str, Any], bytes]:
    try:
        data = path.read_bytes()
    except FileNotFoundError as error:
        raise StrategyError(f"{label} not found: {path}") from error
    try:
        document = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise StrategyError(f"{label} is not valid JSON: {error}") from error
    if not isinstance(document, dict):
        raise StrategyError(f"{label} must be a JSON object")
    return document, data


def load_catalogue(path: Path = DEFAULT_CATALOGUE_PATH) -> Catalogue:
    path = Path(path)
    document, data = _read_json_object(path, "catalogue")
    unknown = sorted(set(document) - CATALOGUE_KEYS)
    if unknown:
        raise StrategyError(f"unknown catalogue fields: {', '.join(unknown)}")
    version = document.get("version")
    if isinstance(version, bool) or not isinstance(version, int) or version <= 0:
        raise StrategyError("catalogue version must be a positive integer")
    sports = document.get("sports")
    if (
        not isinstance(sports, list)
        or not sports
        or not all(isinstance(item, str) and item for item in sports)
        or len(set(sports)) != len(sports)
    ):
        raise StrategyError("catalogue sports must be a non-empty array of unique strings")

    raw_classes = document.get("market_classes")
    if not isinstance(raw_classes, list) or not raw_classes:
        raise StrategyError("market_classes must be a non-empty array")
    classes: list[ClassDefinition] = []
    seen: set[str] = set()
    for index, item in enumerate(raw_classes):
        if not isinstance(item, dict):
            raise StrategyError(f"market class {index} must be an object")
        identifier = item.get("id")
        if not isinstance(identifier, str) or not identifier or identifier in seen:
            raise StrategyError(f"market class {index} has a missing or duplicate id")
        seen.add(identifier)
        unknown_class = sorted(set(item) - MARKET_CLASS_KEYS)
        if unknown_class:
            raise StrategyError(
                f"market class {identifier} has unknown fields: {', '.join(unknown_class)}"
            )
        sport = item.get("sport")
        market_type = item.get("market_type")
        scope = item.get("scope")
        if sport not in sports or not isinstance(market_type, str) or not isinstance(scope, str):
            raise StrategyError(f"market class {identifier} has invalid sport/type/scope")
        raw_patterns = item.get("venue_patterns")
        if not isinstance(raw_patterns, dict):
            raise StrategyError(f"market class {identifier} needs venue_patterns")
        # Empty patterns are legal only for classes a family classifies:
        # esports game families, or the points classes checked below.
        if not raw_patterns and sport != "esports" and market_type not in LEAGUE_MARKET_TYPES:
            raise StrategyError(f"market class {identifier} needs venue_patterns")
        if market_type in LEAGUE_MARKET_TYPES and (raw_patterns or scope != "full_game"):
            raise StrategyError(
                f"market class {identifier}: points classes take no venue_patterns and scope full_game"
            )
        venue_patterns: dict[str, dict[str, tuple[str, ...]]] = {}
        for venue, fields in raw_patterns.items():
            if venue not in ("kalshi", "polymarket", "limitless") or not isinstance(fields, dict):
                raise StrategyError(f"market class {identifier} has invalid venue patterns")
            venue_patterns[venue] = {}
            for field_name, expressions in fields.items():
                if not isinstance(expressions, list) or not expressions or not all(
                    isinstance(expression, str) for expression in expressions
                ):
                    raise StrategyError(
                        f"market class {identifier} pattern {venue}.{field_name} must be a string array"
                    )
                for expression in expressions:
                    try:
                        re.compile(expression)
                    except re.error as error:
                        raise StrategyError(
                            f"market class {identifier} has invalid regex {expression!r}: {error}"
                        ) from error
                venue_patterns[venue][field_name] = tuple(expressions)
        classes.append(
            ClassDefinition(identifier, sport, market_type, scope, venue_patterns)
        )

    game_families = _load_game_families(document, sports)
    league_families = _load_league_families(
        document,
        sports,
        {definition.id: definition for definition in classes},
        frozenset(tag for family in game_families for tag in family.polymarket_game_tags),
    )
    referenced = {
        mapping.canonical_class
        for family in league_families
        for mappings in family.venue_products.values()
        for mapping in mappings
    }
    unreferenced = sorted(
        definition.id
        for definition in classes
        if definition.market_type in LEAGUE_MARKET_TYPES and definition.id not in referenced
    )
    if unreferenced:
        raise StrategyError(f"points classes no league_family maps: {', '.join(unreferenced)}")

    tags = document.get("polymarket_tags")
    if not isinstance(tags, list) or not tags or not all(isinstance(item, str) for item in tags):
        raise StrategyError("polymarket_tags must be a non-empty string array")
    raw_categories = document.get("limitless_category_ids", [])
    if not isinstance(raw_categories, list) or any(
        isinstance(item, bool) or not isinstance(item, int) or item <= 0
        for item in raw_categories
    ):
        raise StrategyError("limitless_category_ids must be an array of positive integers")
    if len(set(raw_categories)) != len(raw_categories):
        raise StrategyError("limitless_category_ids must be unique")
    limitless_category_ids = tuple(raw_categories)

    known = document.get("known_rule_templates", [])
    if not isinstance(known, list) or not all(isinstance(item, str) for item in known):
        raise StrategyError("known_rule_templates must be a string array")
    raw_aliases = document.get("participant_aliases", {})
    if not isinstance(raw_aliases, dict):
        raise StrategyError("participant_aliases must be an object")
    participant_aliases: dict[str, str] = {}
    for preferred, aliases in raw_aliases.items():
        preferred_key = canonical_participant(str(preferred))
        if not preferred_key or not isinstance(aliases, list) or not all(
            isinstance(alias, str) for alias in aliases
        ):
            raise StrategyError(
                "participant_aliases values must be string arrays under a usable preferred name"
            )
        for alias in (preferred, *aliases):
            alias_key = canonical_participant(alias)
            if not alias_key:
                raise StrategyError("participant aliases must remain non-empty after canonicalization")
            existing = participant_aliases.get(alias_key)
            if existing is not None and existing != preferred_key:
                raise StrategyError(f"participant alias {alias!r} maps to more than one preferred name")
            participant_aliases[alias_key] = preferred_key

    return Catalogue(
        version=version,
        sha256=hashlib.sha256(data).hexdigest(),
        source_path=str(path),
        sports=tuple(sports),
        polymarket_tags=tuple(tags),
        limitless_category_ids=limitless_category_ids,
        participant_aliases=participant_aliases,
        classes=tuple(classes),
        game_families=game_families,
        known_rule_templates=frozenset(known),
        league_families=league_families,
    )


def load_strategy(path: Path, *, catalogue_path: Path = DEFAULT_CATALOGUE_PATH) -> Strategy:
    """Load a strategy file and resolve it against the shipped catalogue.

    The strategy says what to select; the catalogue says how venues name
    things. Only the strategy file is consumer-owned.
    """
    path = Path(path)
    document, _ = _read_json_object(path, "strategy")

    unknown = sorted(set(document) - TOP_LEVEL_KEYS)
    if unknown:
        raise StrategyError(f"unknown strategy fields: {', '.join(unknown)}")

    sports = document.get("sports")
    if not isinstance(sports, list) or not sports or not all(isinstance(item, str) for item in sports):
        raise StrategyError("sports must be a non-empty string array")
    catalogue = load_catalogue(catalogue_path)
    outside = sorted(set(sports) - set(catalogue.sports))
    if outside:
        raise StrategyError(f"sports not in the catalogue: {', '.join(outside)}")
    # Only the strategy's sports are resolved; other catalogue entries are inert.
    classes = [definition for definition in catalogue.classes if definition.sport in sports]
    game_families = tuple(family for family in catalogue.game_families if family.sport in sports)
    league_families = tuple(
        family for family in catalogue.league_families if family.sport in sports
    )
    selection = document.get("selection")
    if not isinstance(selection, dict):
        raise StrategyError("selection must be an object")

    minimum_venues = _positive_integer(selection, "minimum_venues")
    preferred_venues = _positive_integer(selection, "preferred_venues")
    if minimum_venues < 2 or preferred_venues < minimum_venues or preferred_venues > 3:
        raise StrategyError("venue thresholds must satisfy 2 <= minimum <= preferred <= 3")

    unknown_selection = sorted(set(selection) - SELECTION_KEYS)
    if unknown_selection:
        raise StrategyError(f"unknown selection fields: {', '.join(unknown_selection)}")
    continuity_hold_enabled = selection.get("continuity_hold_enabled")
    if not isinstance(continuity_hold_enabled, bool):
        raise StrategyError("continuity_hold_enabled must be a boolean")
    terminal_clamp_seconds = _positive_integer(selection, "terminal_clamp_seconds")
    continuity_degraded_after_seconds = _positive_integer(
        selection, "continuity_degraded_after_seconds"
    )
    if continuity_degraded_after_seconds >= terminal_clamp_seconds:
        raise StrategyError(
            "continuity_degraded_after_seconds must be less than terminal_clamp_seconds"
        )

    budgets = document.get("target_budgets")
    if (
        not isinstance(budgets, dict)
        or not {"kalshi", "polymarket"} <= set(budgets)
        or not set(budgets) <= set(ALL_VENUES)
    ):
        raise StrategyError("target_budgets must name kalshi and polymarket, with only supported optional venues")
    if any(
        isinstance(value, bool) or not isinstance(value, int) or value <= 0
        for value in budgets.values()
    ):
        raise StrategyError("target budgets must be positive integers")
    # A venue left out is not captured. It keeps an entry, because every report
    # and generation names all supported venues, but it is never asked.
    target_budgets = {"limitless": 0, **budgets}
    side_catalogue = None
    digest = catalogue.sha256
    if set(budgets).intersection(SIDE_VENUES):
        if budgets.get("hyperliquid", 0) > 250:
            raise StrategyError("hyperliquid budget exceeds 250 coins")
        for venue in SIDE_VENUES:
            target_budgets.setdefault(venue, 0)
        side_catalogue, data = _read_json_object(
            DEFAULT_CATALOGUE_PATH.with_name("side_catalogue.json"), "side catalogue"
        )
        digest = hashlib.sha256(bytes.fromhex(digest) + data).hexdigest()

    version = document.get("version", 1)
    if isinstance(version, bool) or not isinstance(version, int) or version <= 0:
        raise StrategyError("version must be a positive integer")

    scope = _load_scope(document.get("scope"), sports, classes, game_families)
    maximum_markets_per_bundle = _optional_positive_integer(selection, "maximum_markets_per_bundle")
    maximum_markets = _optional_positive_integer(selection, "maximum_markets")
    ranking = _load_ranking(document.get("ranking"), classes, game_families)

    return Strategy(
        version=version,
        sports=tuple(sports),
        minimum_venues=minimum_venues,
        preferred_venues=preferred_venues,
        discovery_horizon_seconds=_positive_integer(selection, "discovery_horizon_seconds"),
        pre_event_seconds=_positive_integer(selection, "pre_event_seconds"),
        run_interval_seconds=_positive_integer(selection, "run_interval_seconds"),
        subscription_guard_seconds=_positive_integer(selection, "subscription_guard_seconds"),
        event_time_tolerance_seconds=_positive_integer(selection, "event_time_tolerance_seconds"),
        minimum_market_age_seconds=_positive_integer(selection, "minimum_market_age_seconds"),
        minimum_combined_moneyline_volume_usd=_positive_number(
            selection, "minimum_combined_moneyline_volume_usd"
        ),
        post_start_retention_seconds=_positive_integer(selection, "post_start_retention_seconds"),
        terminal_clamp_seconds=terminal_clamp_seconds,
        continuity_degraded_after_seconds=continuity_degraded_after_seconds,
        continuity_hold_enabled=continuity_hold_enabled,
        maximum_bundles=_positive_integer(selection, "maximum_bundles"),
        target_budgets=target_budgets,
        polymarket_tags=catalogue.polymarket_tags,
        limitless_category_ids=catalogue.limitless_category_ids,
        participant_aliases=catalogue.participant_aliases,
        classes=tuple(classes),
        game_families=game_families,
        league_families=league_families,
        known_rule_templates=catalogue.known_rule_templates,
        source_path=str(path),
        scope=scope,
        maximum_markets_per_bundle=maximum_markets_per_bundle,
        maximum_markets=maximum_markets,
        ranking=ranking,
        catalogue_version=catalogue.version,
        catalogue_sha256=digest,
        side_catalogue=side_catalogue,
        catalogue_source=catalogue.source_path,
    )
