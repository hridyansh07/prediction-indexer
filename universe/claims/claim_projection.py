"""Claims for one run, recomputed from its market projection.

Relations are a property of claims, not of market pairs: `analysis.masks.
relationship` reads two outcome subsets and no other field. So Universe stores
which claim each market expresses and how claims relate, and never a row per
market pair per run.

The projection document already carries every input the mask engine reads --
`venue_markets` has title, parameters, outcome labels and subscription ids;
`venue_events` has the series format; `events` has the participants -- so claims
are recomputed here from the run's own projection, with no database read and no
targeter change. That is what lets the whole archive re-project.

Two things must match what the targeter did, not merely resemble it. Claims are
grouped **per candidate bundle**, because that is the unit the targeter derives
relationships over, and they are computed over the bundle **minus its excluded
markets**, because `selection.py` derives the report's relationships from
`derive_bundle_relationships(bundle, excluded_market_ids=excluded)`. Recomputing
over every market instead produces relations the report legitimately does not
contain -- and asserts equivalences over markets the targeter had already judged
untrustworthy.

A market whose parameter the projection corrected (see
`docs/specs/UNIVERSE_TOTALS_DIRECTION_V1.md`) is the one exception to checking
against the report: the report derived its relations from the uncorrected
value, so relations naming such a market are checked against the relationships
the targeter code derives from the corrected rebuilt bundle.

Recomputation is the risk: a bundle rebuilt here must compile the same masks the
targeter compiled at report time. `verify_claims` is the standing check, and it
is deliberately asymmetric. A relation the claims *invent* is a guessed
cross-venue equivalence and rejects the run. A relation the claims *miss* is a
visible false negative, which `AGENTS.md` prefers to a guess, so it is counted
and surfaced rather than raised -- an unreachable claim costs coverage, not
correctness.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from analysis.claims import (
    CLAIM_ALGEBRA_VERSION,
    CLAIM_IDENTITY_VERSION,
    UNINFORMATIVE_RELATIONS,
    implied_market_relations,
)
from targeter.v2.models import (
    ActivationEvidence,
    CanonicalEvent,
    CanonicalMarket,
    ClassificationEvidence,
    EventBundle,
    parse_timestamp,
)
from targeter.v2.relationships import derive_bundle_claims, derive_bundle_relationships
from universe.derive.market_projection import MarketProjectionError, league_fields


_RECONSTRUCTED_CLASSIFICATION = (
    ClassificationEvidence(
        "universe-claim-reconstruction", "reconstructed", "reconstructed"
    ),
)


# Added to `market_exclusions` only *after* the report's relationships are
# derived, so a market carrying this and nothing else was still in scope for
# that derivation. Every other reason predates it.
_POST_DERIVATION_EXCLUSION = "no_modeled_cross_venue_relationship"


def _excluded_markets(decision: Mapping[str, Any]) -> frozenset[str]:
    """The markets the targeter had already dropped when it derived relations."""
    exclusions = decision.get("market_exclusions") or {}
    if not isinstance(exclusions, Mapping):
        return frozenset()
    return frozenset(
        target_id
        for target_id, reasons in exclusions.items()
        if set(reasons or ()) - {_POST_DERIVATION_EXCLUSION}
    )


def project_claims(
    projection: Mapping[str, Any],
    *,
    event_id_for_bundle: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Return the claim rows one run's projection implies.

    Raises ``MarketProjectionError`` when the recomputed claims assert a
    cross-venue relation the report did not record.

    Offline migration may supply ``relations=None`` when v6 did not retain
    the candidate's report context. Derive its market claims, but neither
    verify nor emit relations without that evidence. Ingestion's closed
    projection validator requires a list, so it never takes this path.
    """
    verification_available = projection["relations"] is not None
    # One raw projection event is one candidate bundle, which is the unit the
    # targeter derives relationships over. `event_id_for_bundle` maps that
    # bundle onto the umbrella event the resolved projection assigned it, so a
    # stored claim references the canonical event without the grouping ever
    # merging two bundles that happen to share one.
    events = {row["event_id"]: row for row in projection["events"]}
    exclusions = {
        row["event_id"]: _excluded_markets(row) for row in projection["decisions"]
    }
    venue_events: dict[str, list[Mapping[str, Any]]] = {}
    for row in projection["venue_events"]:
        venue_events.setdefault(row["event_id"], []).append(row)
    venue_markets: dict[str, list[Mapping[str, Any]]] = {}
    for row in projection["venue_markets"]:
        venue_markets.setdefault(row["event_id"], []).append(row)

    corrected = {
        (row["venue"], row["venue_market_id"])
        for row in projection.get("corrections", ())
    }
    # Markets whose recorded relations are stale because the report derived
    # them from a parameter this projection corrected, and the relations the
    # targeter code derives for them from the corrected bundle instead.
    rederived: list[dict[str, Any]] = []
    rederived_markets: set[tuple[str, str]] = set()

    unreconstructed = 0
    claims: dict[str, dict[str, Any]] = {}
    relations: dict[tuple[str, str, str], dict[str, Any]] = {}
    market_claims: dict[tuple[str, str, str], dict[str, Any]] = {}
    implied: set[tuple[str, str, str]] = set()

    for event_id in sorted(events):
        bundle = rebuild_bundle(
            events[event_id],
            venue_events.get(event_id, ()),
            venue_markets.get(event_id, ()),
        )
        if bundle is None:
            # A bundle that cannot be rebuilt contributes no claims. Counting it
            # keeps that visible; silently skipping would make missing evidence
            # look like ordinary absence.
            unreconstructed += 1
            continue
        resolved_event_id = (event_id_for_bundle or {}).get(
            events[event_id]["source_bundle_id"], event_id
        )
        groups = derive_bundle_claims(
            bundle, excluded_market_ids=exclusions.get(event_id, frozenset())
        )
        touched = {
            (row["venue"], row["venue_market_id"])
            for row in venue_markets.get(event_id, ())
        } & corrected
        if touched and verification_available:
            analysis = derive_bundle_relationships(
                bundle, excluded_market_ids=exclusions.get(event_id, frozenset())
            )
            rederived_markets |= touched
            for relation in analysis.relationships:
                members = [
                    {
                        "venue": venue,
                        "venue_market_id": native,
                        "claim_key": claim_key,
                    }
                    for venue, native, claim_key in (
                        _split(relation.left),
                        _split(relation.right),
                    )
                ]
                if any((m["venue"], m["venue_market_id"]) in touched for m in members):
                    rederived.append(
                        {"relation_type": relation.relationship, "members": members}
                    )
        implied |= implied_market_relations(groups)
        for group in groups:
            for claim in group.claims:
                claims.setdefault(
                    claim.claim_id,
                    {
                        "claim_id": claim.claim_id,
                        "space_shape_id": claim.space_shape_id,
                        "scope": claim.scope,
                        "coverage": group.coverage,
                        "outcome_key_count": len(claim.outcome_keys),
                        "claim_identity_version": CLAIM_IDENTITY_VERSION,
                    },
                )
                for mask in claim.members:
                    venue, venue_market_id, claim_key = _split(mask.market_key)
                    market_claims.setdefault(
                        (venue, venue_market_id, claim_key),
                        {
                            "venue": venue,
                            "venue_market_id": venue_market_id,
                            "claim_key": claim_key,
                            "claim_id": claim.claim_id,
                            "event_id": resolved_event_id,
                        },
                    )
            for relation in group.relations:
                key = (
                    relation.space_shape_id,
                    relation.left_claim_id,
                    relation.right_claim_id,
                )
                relations.setdefault(
                    key,
                    {
                        "space_shape_id": relation.space_shape_id,
                        "left_claim_id": relation.left_claim_id,
                        "right_claim_id": relation.right_claim_id,
                        "relation_type": relation.relation_type,
                        "algebra_version": CLAIM_ALGEBRA_VERSION,
                    },
                )

    recorded = [
        row
        for row in projection["relations"] or ()
        if not any(
            (member["venue"], member["venue_market_id"]) in rederived_markets
            for member in row["members"]
        )
    ] + rederived
    shortfall = verify_claims(implied, recorded) if verification_available else 0
    return {
        "claims": [claims[key] for key in sorted(claims)],
        "claim_relations": [relations[key] for key in sorted(relations)] if verification_available else [],
        "market_claims": [market_claims[key] for key in sorted(market_claims)],
        "relation_shortfall": shortfall,
        "unreconstructed_bundles": unreconstructed,
    }


def verify_claims(
    implied: set[tuple[str, str, str]],
    recorded: Sequence[Mapping[str, Any]],
) -> int:
    """Compare recomputed claims against the relations the report recorded.

    Returns the number of recorded relations the claims did not reproduce.
    Raises when the claims assert one the report does not have.
    """
    expected: set[tuple[str, str, str]] = set()
    for row in recorded:
        if row["relation_type"] in UNINFORMATIVE_RELATIONS:
            continue
        members = row["members"]
        if len(members) != 2:
            continue
        if members[0]["venue"] == members[1]["venue"]:
            continue
        keys = [_mask_key(member) for member in members]
        kind = row["relation_type"]
        ordered = sorted(keys)
        # Directed relations are written from the member the report named
        # first; flip when sorting reverses that pair, so both sides of the
        # comparison speak the same convention.
        if ordered[0] != keys[0] and kind in {"IMPLICATION", "REVERSE_IMPLICATION"}:
            kind = "REVERSE_IMPLICATION" if kind == "IMPLICATION" else "IMPLICATION"
        expected.add((*ordered, kind))

    invented = implied - expected
    if invented:
        sample = sorted(invented)[:3]
        raise MarketProjectionError(
            f"recomputed claims assert {len(invented)} cross-venue relations the "
            f"report does not record, for example {sample}"
        )
    return len(expected - implied)


def _mask_key(member: Mapping[str, Any]) -> str:
    """The mask key a projected relation member names."""
    base = f"{member['venue']}:{member['venue_market_id']}"
    claim_key = member.get("claim_key") or ""
    return f"{base}#{claim_key}" if claim_key else base


def _split(market_key: str) -> tuple[str, str, str]:
    base, marker, claim = str(market_key).partition("#")
    venue, separator, native = base.partition(":")
    if not separator or not venue or not native:
        raise MarketProjectionError(f"claim member {market_key} is invalid")
    return venue, native, claim if marker else ""


def _league_names_as_matched(events: tuple[CanonicalEvent, ...]) -> tuple[CanonicalEvent, ...] | None:
    """Rename non-reference league events' teams as `_resolve_league_events` did.

    The catalogue keeps each adapter's own team names. Matching renamed every
    non-reference league event's participants, position for position, to the
    reference fixture's names before relationships were derived, so a rebuild
    must too. Uses the matcher's own pairing rule; when it cannot choose, the
    bundle is not rebuilt rather than guessed.
    """
    from dataclasses import replace

    from targeter.v2.matching import LEAGUE_REFERENCE_VENUE
    from targeter.v2.parsing import leagues as league_names

    if not any(e.league_family and e.venue != LEAGUE_REFERENCE_VENUE for e in events):
        return events
    reference = [e for e in events if e.league_family and e.venue == LEAGUE_REFERENCE_VENUE]
    fixtures = {e.participants for e in reference}
    if len(fixtures) != 1:
        return None
    (participants,) = fixtures
    variants = tuple(
        tuple(dict.fromkeys(name for e in reference for name in e.participant_variants[index]))
        for index in range(2)
    )
    renamed = []
    for event in events:
        if not event.league_family or event.venue == LEAGUE_REFERENCE_VENUE:
            renamed.append(event)
            continue
        pairings = league_names.team_pairings(event.participant_variants, variants)
        chosen = league_names.dominant(pairings)
        if chosen is None:
            return None
        order = pairings[chosen][0]
        renamed.append(replace(event, participants=(participants[order[0]], participants[order[1]])))
    return tuple(renamed)


def _rebuilt_league(row: Mapping[str, Any]) -> dict[str, Any]:
    fields = league_fields(row, f"venue event {row.get('venue')}:{row.get('venue_event_id')}")
    if fields:
        fields["participant_variants"] = tuple(
            tuple(side) for side in fields["participant_variants"]
        )
    return fields


def rebuild_bundle(
    event: Mapping[str, Any],
    venue_events: Sequence[Mapping[str, Any]],
    venue_markets: Sequence[Mapping[str, Any]],
) -> EventBundle | None:
    """Rebuild the bundle the targeter compiled, from projection rows alone.

    Returns None when the rows cannot form one, which yields no claims for that
    event rather than a guess.
    """
    participants = tuple(event["participants"])
    if len(participants) != 2 or not venue_events or not venue_markets:
        return None
    activation_at = parse_timestamp(event["activation_at"])
    try:
        events = tuple(
            CanonicalEvent(
                venue=row["venue"],
                venue_event_id=row["venue_event_id"],
                sport=event["sport"],
                league=row.get("league"),
                title=row["title"],
                # Other sports' venue_events carry no participants of their own;
                # the umbrella event's are what `_side_label` resolves a side
                # against, and it maps straight back to the bundle's own list.
                # A league event keeps its own team order, which its name
                # variants follow.
                participants=tuple(row["participants"]) if row.get("league_family") else participants,
                activation_at=activation_at,
                status=row["status"],
                source_ref=row["source_ref"],
                format=row.get("format"),
                fragment_type=row.get("fragment_type"),
                game=event.get("game"),
                topology=event.get("topology"),
                **_rebuilt_league(row),
                # `CanonicalEvent` requires classification and activation
                # evidence for structured esports events. That is the targeter's
                # provenance for *how* it classified, which the projection does
                # not carry and which no mask resolver reads. These stand-ins
                # satisfy the constructor and are named so they can never be
                # mistaken for real evidence; they are never persisted.
                game_evidence=_RECONSTRUCTED_CLASSIFICATION,
                activation_evidence=(
                    ActivationEvidence(
                        activation_at, "structured", "reconstructed", True
                    ),
                ),
            )
            for row in venue_events
        )
        events = _league_names_as_matched(events)
        if events is None:
            return None
        markets = tuple(
            CanonicalMarket(
                venue=row["venue"],
                venue_market_id=row["venue_market_id"],
                venue_event_id=row["venue_event_id"],
                canonical_class=row["canonical_class"],
                market_type=row["market_type"],
                scope=row["scope"],
                title=row["title"],
                parameters=dict(row["parameters"]),
                subscription_ids=tuple(row["subscription_ids"]),
                outcome_labels=tuple(row["outcome_labels"]),
                status=row["status"],
                accepting_orders=bool(row["accepting_orders"]),
                source_ref=row["source_ref"],
            )
            for row in venue_markets
        )
        return EventBundle(
            bundle_id=event["source_bundle_id"],
            sport=event["sport"],
            participants=participants,
            participant_keys=tuple(event["participant_keys"]),
            activation_at=activation_at,
            events=events,
            markets=markets,
            confidence="structured",
            game=event.get("game"),
            topology=event.get("topology"),
        )
    except (ValueError, KeyError, TypeError):
        # A bundle that cannot be rebuilt contributes no claims. The shortfall
        # count in `verify_claims` makes that visible rather than silent.
        return None
