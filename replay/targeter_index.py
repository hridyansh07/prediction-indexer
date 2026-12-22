"""Targeter bundle index: replay's bundle context as immutable files.

Contract: docs/specs/TARGETER_BUNDLE_INDEX_V1.md. Every document is derived by
Universe's own code, called as a library: verified run reads and projections
(`UniverseSync._verified_run`), occurrence and context normalization
(`records._occurrence` / `_retirement`), event identity
(`resolve_market_projection`, against an in-memory alias table), claim
verification (`project_claims`) and outcomes (`bundle_document`). Nothing here
adds semantics; it replaces Universe's SQLite state with in-memory state and
writes the result once.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

INDEX_VERSION = 1
EVENT_FILE_VERSION = 1
# Bump when the derivation changes in a way that alters an event file for the
# same inputs; it is part of every event's input hash.
DERIVATION_VERSION = 3
MAX_EVENT_FILE_BYTES = 1024 * 1024 * 1024
MAX_INDEX_BYTES = 256 * 1024 * 1024
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_IDENTITY_SCHEMA = """
CREATE TABLE umbrella_events (
    event_id TEXT PRIMARY KEY,
    identity_version INTEGER NOT NULL,
    identity_activation_date TEXT NOT NULL,
    identity_ordinal INTEGER NOT NULL,
    sport TEXT NOT NULL,
    game TEXT,
    topology TEXT,
    participant_keys_json TEXT NOT NULL
);
CREATE TABLE venue_events (
    venue TEXT NOT NULL,
    venue_event_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY(venue, venue_event_id)
);
"""


class TargeterIndexError(ValueError):
    """The index cannot be built or read as its specification requires."""


def canonical_bytes(value: Any) -> bytes:
    return (
        json.dumps(value, allow_nan=False, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        + "\n"
    ).encode("utf-8")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass
class _Run:
    run_id: str
    generated_at: str
    generated_at_ns: int
    manifest_key: str
    manifest_sha256: str
    report_key: str
    report_sha256: str


@dataclass
class _Event:
    """Universe's stored rows for one umbrella event, as of the newest run."""

    event: dict[str, Any]
    venue_events: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    venue_markets: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    runs: dict[str, str] = field(default_factory=dict)  # run_id -> manifest_sha256


class _State:
    def __init__(self) -> None:
        self.runs: dict[str, _Run] = {}
        self.failures: list[dict[str, str]] = []
        self.contexts: dict[str, dict[str, Any]] = {}
        # bundle_id -> run_id -> occurrence (without context)
        self.occurrences: dict[str, dict[str, dict[str, Any]]] = {}
        self.complete: dict[tuple[str, str], str] = {}  # (run, bundle) -> context sha
        self.retirements: dict[str, list[tuple[str, str]]] = {}  # bundle -> [(run, disposition)]
        self.events: dict[str, _Event] = {}
        self.bundle_events: dict[str, set[str]] = {}
        self.selected_markets: dict[tuple[str, str], list[tuple[str, str]]] = {}
        self.terms: dict[str, dict[tuple[str, str], dict[str, Any]]] = {}  # run -> market -> term
        self.claim_ids: dict[tuple[str, str, str], set[str]] = {}
        # The space shapes those claims were drawn from, and what the market meant then.
        self.claim_shapes: dict[tuple[str, str, str], set[str]] = {}
        self.claim_meanings: dict[tuple[str, str, str], set[str]] = {}
        self.identity = sqlite3.connect(":memory:")
        self.identity.row_factory = sqlite3.Row
        self.identity.executescript(_IDENTITY_SCHEMA)


def _discover(store, start: datetime | None, end: datetime | None) -> list[str]:
    from targeter.v2.manifest import manifest_run_id, manifest_run_instant

    keys = []
    for key in store.list_keys("targeter-v2/runs/"):
        if not key.endswith("/run_manifest.json"):
            continue
        instant = manifest_run_instant(key)
        if (start is None or instant >= start) and (end is None or instant < end):
            keys.append(key)
    return sorted(set(keys), key=manifest_run_id)


def _origin_context(state: _State, run: _Run, row: Mapping[str, Any], label: str) -> dict[str, Any]:
    """`UniverseSync._resolve_origin_context` against the index's own state."""
    from universe.ingest.sync import _projected_targets

    bundle_id = row["bundle_id"]
    origin_run_id = row["origin_run_id"]
    if origin_run_id >= run.run_id:
        raise TargeterIndexError(f"{label} {bundle_id} origin is not older than its occurrence")
    origin = state.runs.get(origin_run_id)
    sha = state.complete.get((origin_run_id, bundle_id))
    if origin is None or sha is None:
        raise TargeterIndexError(f"{label} {bundle_id} has no complete origin occurrence in the index")
    if (
        origin.manifest_key != row["origin_archive_manifest_key"]
        or origin.manifest_sha256 != row["origin_archive_manifest_sha256"]
        or origin.report_sha256 != row["origin_report_sha256"]
    ):
        raise TargeterIndexError(f"bundle {bundle_id} origin {origin_run_id} conflicts with indexed evidence")
    context = state.contexts[sha]
    if (
        row.get("activation_at") != context["activation_at"]
        or row.get("capture_start_at") != context["capture_start_at"]
        or _projected_targets(row.get("targets")) != context["targets"]
    ):
        raise TargeterIndexError(f"{label} {bundle_id} disagrees with its immutable origin")
    return context


def _ingest(state: _State, verified) -> None:
    """Apply one verified run, all or nothing, as Universe's ingest would."""
    from targeter.v2.models import parse_timestamp
    from universe.claims.claim_projection import project_claims
    from universe.derive.event_identity import resolve_market_projection
    from universe.ingest.sync import _complete_context
    from universe.store.records import _canonical_json_value, _occurrence, _retirement

    manifest = verified.manifest
    generated = parse_timestamp(manifest.generated_at)
    run = _Run(
        run_id=manifest.run_id,
        generated_at=manifest.generated_at,
        generated_at_ns=(generated - _EPOCH) // timedelta(microseconds=1) * 1000,
        manifest_key=manifest.key,
        manifest_sha256=verified.manifest_stored.sha256,
        report_key=verified.report_item.key,
        report_sha256=verified.report_item.stored.sha256,
    )

    occurrences = []
    for row in verified.projected:
        context = (
            _complete_context(row)
            if row["occurrence_kind"] == "complete"
            else _origin_context(state, run, row, "retained bundle")
        )
        occurrences.append(
            _occurrence(
                {
                    "run_id": run.run_id,
                    "bundle_id": row["bundle_id"],
                    "occurrence_kind": row["occurrence_kind"],
                    "origin_run_id": row["origin_run_id"],
                    "continuity_selected": row["continuity_selected"],
                    "continuity_disposition": row["continuity_disposition"],
                    "context": context,
                },
                expected_run_id=run.run_id,
            )
        )
    retirements = [
        _retirement(
            {
                "run_id": run.run_id,
                "bundle_id": row["bundle_id"],
                "origin_run_id": row["origin_run_id"],
                "disposition": row["disposition"],
                "terminal_observed": row["terminal_observed"],
                "context": _origin_context(state, run, row, "retired bundle"),
            },
            expected_run_id=run.run_id,
        )
        for row in verified.retirements
    ]

    raw = verified.market_projection
    claims = project_claims(raw)  # raises on a recorded-relation conflict
    selected: dict[str, list[tuple[str, str]]] = {}
    for row in raw["selected_markets"]:
        selected.setdefault(row["bundle_id"], []).append((row["venue"], row["venue_market_id"]))
    selected_markets: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for occurrence in occurrences:
        bundle_id = occurrence["bundle_id"]
        markets = selected.get(bundle_id)
        if markets is None and occurrence["occurrence_kind"] == "retained":
            markets = state.selected_markets.get((occurrence["origin_run_id"], bundle_id))
            if markets is None:
                raise TargeterIndexError(f"retained bundle {bundle_id} has no market-universe origin")
        selected_markets[(run.run_id, bundle_id)] = sorted(markets or ())
    with state.identity:
        resolved = resolve_market_projection(state.identity, raw)
        for event in resolved["events"]:
            state.identity.execute(
                """INSERT OR IGNORE INTO umbrella_events VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    event["event_id"], event["identity_version"],
                    event["identity_activation_date"], event["identity_ordinal"],
                    event["sport"], event["game"], event["topology"],
                    _canonical_json_value(event["participant_keys"]),
                ),
            )
        for venue_event in resolved["venue_events"]:
            state.identity.execute(
                "INSERT OR IGNORE INTO venue_events VALUES (?, ?, ?)",
                (venue_event["venue"], venue_event["venue_event_id"], venue_event["event_id"]),
            )

    # Commit to in-memory state only after every check above passed.
    state.runs[run.run_id] = run
    for occurrence in occurrences:
        context = occurrence["context"]
        sha = occurrence["context_sha256"]
        state.contexts.setdefault(sha, context)
        if occurrence["occurrence_kind"] == "complete":
            state.complete[(run.run_id, occurrence["bundle_id"])] = sha
        state.occurrences.setdefault(occurrence["bundle_id"], {})[run.run_id] = {
            key: occurrence[key]
            for key in (
                "occurrence_kind", "origin_run_id", "continuity_selected",
                "continuity_disposition", "context_sha256",
            )
        }
    for retirement in retirements:
        state.retirements.setdefault(retirement["bundle_id"], []).append(
            (run.run_id, retirement["disposition"])
        )
    for event in resolved["events"]:
        stored = state.events.get(event["event_id"])
        if stored is None:
            # Universe keeps the first-seen activation and participants.
            state.events[event["event_id"]] = stored = _Event(
                {
                    "event_id": event["event_id"],
                    "sport": event["sport"],
                    "game": event["game"],
                    "topology": event["topology"],
                    "activation_at": event["activation_at"],
                    "participants": list(event["participants"]),
                    "participant_keys": list(event["participant_keys"]),
                }
            )
        stored.runs[run.run_id] = run.manifest_sha256
    for venue_event in resolved["venue_events"]:
        state.events[venue_event["event_id"]].venue_events[
            (venue_event["venue"], venue_event["venue_event_id"])
        ] = dict(venue_event)
    for market in resolved["venue_markets"]:
        state.events[market["event_id"]].venue_markets[
            (market["venue"], market["venue_market_id"])
        ] = dict(market)
    # Universe resolves a bundle's event through its origin (complete) runs' decisions.
    complete_here = {
        occurrence["bundle_id"] for occurrence in occurrences
        if occurrence["occurrence_kind"] == "complete"
    }
    for decision in resolved["decisions"]:
        if decision["bundle_id"] in complete_here:
            state.bundle_events.setdefault(decision["bundle_id"], set()).add(decision["event_id"])
    for key, markets in selected_markets.items():
        state.selected_markets[key] = markets
    state.terms[run.run_id] = {
        (term["venue"], term["venue_market_id"]): term for term in verified.execution_terms
    }
    shapes = {claim["claim_id"]: claim["space_shape_id"] for claim in claims["claims"]}
    run_events = {event["event_id"]: event for event in resolved["events"]}
    run_venue_events = {
        (row["venue"], row["venue_event_id"]): row for row in resolved["venue_events"]
    }
    meanings = {
        (row["venue"], row["venue_market_id"]): _market_meaning(
            run_events[row["event_id"]],
            run_venue_events[(row["venue"], row["venue_event_id"])],
            row,
        )
        for row in resolved["venue_markets"]
    }
    for member in claims["market_claims"]:
        key = (member["venue"], member["venue_market_id"], member["claim_key"])
        state.claim_ids.setdefault(key, set()).add(member["claim_id"])
        state.claim_shapes.setdefault(key, set()).add(shapes[member["claim_id"]])
        state.claim_meanings.setdefault(key, set()).add(meanings[key[:2]])


def _market_meaning(
    event: Mapping[str, Any], venue_event: Mapping[str, Any], market: Mapping[str, Any]
) -> str:
    """Everything a market's claims are resolved from, except the listed ladder."""
    return _sha256(canonical_bytes({
        "participants": event["participants"],
        "venue_event_id": market["venue_event_id"],
        "venue_participants": venue_event.get("participants"),
        "league_family": venue_event.get("league_family"),
        "ties_possible": venue_event.get("ties_possible"),
        "format": venue_event.get("format"),
        "fragment_type": venue_event.get("fragment_type"),
        **{
            name: market[name]
            for name in (
                "canonical_class", "market_type", "scope", "title", "parameters",
                "subscription_ids", "outcome_labels",
            )
        },
    }))


def _selection_record(state: _State, bundle_id: str, run_id: str) -> dict[str, Any]:
    """`universe.store.records._selection_record` from in-memory rows."""
    occurrence = state.occurrences[bundle_id][run_id]
    context = state.contexts[occurrence["context_sha256"]]
    run = state.runs[run_id]
    origin = state.runs[occurrence["origin_run_id"]]
    retirement = None
    retired = sorted(
        state.retirements.get(bundle_id, ()),
        key=lambda item: (state.runs[item[0]].generated_at_ns, item[0]),
    )
    if retired:
        retired_run_id, disposition = retired[0]
        source = state.runs[retired_run_id]
        retirement = {
            "retired_at": source.generated_at,
            "disposition": disposition,
            "terminal_observed_at": (
                source.generated_at if disposition == "all_markets_terminal" else None
            ),
            "source": {
                "run_id": source.run_id,
                "manifest_key": source.manifest_key,
                "manifest_sha256": source.manifest_sha256,
                "report_key": source.report_key,
                "report_sha256": source.report_sha256,
            },
        }
    return {
        "run_id": run_id,
        "generated_at": run.generated_at,
        "bundle_id": bundle_id,
        "occurrence_kind": occurrence["occurrence_kind"],
        "continuity_selected": occurrence["continuity_selected"],
        "continuity_disposition": occurrence["continuity_disposition"],
        "sport": context["sport"],
        "game": context["game"],
        "topology": context["topology"],
        "activation_at": context["activation_at"],
        "capture_start_at": context["capture_start_at"],
        "retirement": retirement,
        "source": {
            "manifest_key": run.manifest_key,
            "manifest_sha256": run.manifest_sha256,
            "report_key": run.report_key,
            "report_sha256": run.report_sha256,
        },
        "origin": {
            "run_id": origin.run_id,
            "generated_at": origin.generated_at,
            "manifest_key": origin.manifest_key,
            "manifest_sha256": origin.manifest_sha256,
            "report_key": origin.report_key,
            "report_sha256": origin.report_sha256,
        },
    }


def _execution_terms(state: _State, bundle_id: str) -> dict[str, Any]:
    """The Universe read path's per-market change-point fold, without its byte budget."""
    from universe.derive.execution_terms import observation_ns

    folded: dict[str, dict[str, Any]] = {}
    runs = sorted(
        state.occurrences.get(bundle_id, {}),
        key=lambda run_id: (state.runs[run_id].generated_at_ns, run_id),
    )
    for run_id in runs:
        terms = state.terms.get(run_id, {})
        for venue, market in state.selected_markets.get((run_id, bundle_id), ()):
            term = terms.get((venue, market))
            if term is None:
                continue
            mid = f"{venue}:{market}"
            entry = folded.setdefault(mid, {"status": "observed", "changes": []})
            changes = entry["changes"]
            if not changes or term["taker_delay_ms"] != changes[-1]["taker_delay_ms"]:
                if changes and observation_ns(term["observed_at"]) <= observation_ns(changes[-1]["from"]):
                    raise TargeterIndexError("execution terms change points are not strictly time ordered")
                changes.append({"from": term["observed_at"], "taker_delay_ms": term["taker_delay_ms"]})
    return folded


def _outcomes(state: _State, bundle_id: str) -> dict[str, Any]:
    from universe.claims.outcomes import bundle_document

    events = state.bundle_events.get(bundle_id, set())
    if len(events) != 1:
        raise TargeterIndexError(f"bundle {bundle_id} maps to {len(events)} events")
    stored = state.events[next(iter(events))]
    event = {**stored.event, "source_bundle_id": bundle_id}
    venue_events = [stored.venue_events[key] for key in sorted(stored.venue_events)]
    venue_markets = [stored.venue_markets[key] for key in sorted(stored.venue_markets)]

    def matches(venue, native, claim_key, claim_id, shape):
        key = (venue, native, claim_key)
        recorded = state.claim_ids.get(key)
        if not recorded or claim_id in recorded:
            return True
        if shape in state.claim_shapes[key]:
            return False
        # Every recorded ID names a subset of another space shape, so the IDs
        # cannot agree or disagree with this one: outcome keys are ranks within
        # the listed ladder. Compare what the market meant instead.
        market = stored.venue_markets[(venue, native)]
        venue_event = stored.venue_events[(venue, market["venue_event_id"])]
        return state.claim_meanings[key] == {_market_meaning(stored.event, venue_event, market)}

    return bundle_document(
        event, venue_events, venue_markets,
        recorded_claim_matches=matches,
        execution_terms=_execution_terms(state, bundle_id),
    )


def _event_document(state: _State, event_id: str, bundle_ids: list[str]) -> tuple[dict[str, Any], str]:
    stored = state.events[event_id]
    contexts: dict[str, dict[str, Any]] = {}
    bundles: dict[str, Any] = {}
    for bundle_id in bundle_ids:
        runs = sorted(
            state.occurrences[bundle_id],
            key=lambda run_id: (state.runs[run_id].generated_at_ns, run_id, bundle_id),
        )
        history = [_selection_record(state, bundle_id, run_id) for run_id in runs]
        selections = {}
        for record in history:
            sha = state.occurrences[bundle_id][record["run_id"]]["context_sha256"]
            contexts[sha] = state.contexts[sha]
            selections[record["run_id"]] = {**record, "context_sha256": sha}
        bundles[bundle_id] = {
            "history": history,
            "selections": selections,
            "outcomes": _outcomes(state, bundle_id),
        }
    contributing = sorted(
        {**stored.runs, **{run_id: state.runs[run_id].manifest_sha256
                           for bundle_id in bundle_ids
                           for run_id, _ in state.retirements.get(bundle_id, ())}}.items()
    )
    input_sha256 = _sha256(canonical_bytes({
        "derivation_version": DERIVATION_VERSION,
        "event_id": event_id,
        "runs": [{"run_id": run_id, "manifest_sha256": sha} for run_id, sha in contributing],
    }))
    document = {
        "version": EVENT_FILE_VERSION,
        "event_id": event_id,
        "input_sha256": input_sha256,
        "contexts": contexts,
        "bundles": bundles,
    }
    return document, input_sha256


def _write_durable(path: Path, data: bytes) -> None:
    from replay.supervisor import fsync_directory, write_bytes_durable

    write_bytes_durable(path, data)
    fsync_directory(path.parent)


def build_index(
    store,
    out: Path,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    code_revision: str,
    temp_root: Path | None = None,
    log=None,
) -> dict[str, Any]:
    from universe.ingest.sync import UniverseSync
    from targeter.v2.manifest import manifest_run_id

    out = Path(out)
    (out / "events").mkdir(parents=True, exist_ok=True)
    temp_root = Path(temp_root or tempfile.mkdtemp(prefix="targeter-index-"))
    sync = UniverseSync(None, store, temporary_directory=temp_root)
    state = _State()
    try:
        return _build(state, sync, store, out, start, end, code_revision, log)
    finally:
        state.identity.close()


def _build(state, sync, store, out, start, end, code_revision, log) -> dict[str, Any]:
    from targeter.v2.manifest import manifest_run_id

    keys = _discover(store, start, end)
    for position, key in enumerate(keys, 1):
        try:
            verified = sync._verified_run(key, expected_manifest_sha256=None, expected_report_sha256=None)
            _ingest(state, verified)
        except Exception as error:  # noqa: BLE001 - every failed run stays visible
            state.failures.append(
                {"run_id": manifest_run_id(key), "reason": f"{type(error).__name__}: {error}"}
            )
        finally:
            verified = None
        if log:
            log(f"{position}/{len(keys)} {manifest_run_id(key)} failures={len(state.failures)}")

    by_event: dict[str, list[str]] = {}
    bundle_entries: dict[str, Any] = {}
    for bundle_id in sorted(state.occurrences):
        events = state.bundle_events.get(bundle_id, set())
        if len(events) != 1:
            state.failures.append({"run_id": "", "reason": f"bundle {bundle_id} maps to {len(events)} events"})
            continue
        event_id = next(iter(events))
        by_event.setdefault(event_id, []).append(bundle_id)
        bundle_entries[bundle_id] = {"event_id": event_id, "retired": bundle_id in state.retirements}

    event_entries: dict[str, Any] = {}
    for event_id in sorted(by_event):
        try:
            document, input_sha256 = _event_document(state, event_id, by_event[event_id])
        except Exception as error:  # noqa: BLE001
            state.failures.append({"run_id": "", "reason": f"event {event_id}: {type(error).__name__}: {error}"})
            for bundle_id in by_event[event_id]:
                bundle_entries.pop(bundle_id, None)
            continue
        name = f"{event_id.replace(':', '_')}.{input_sha256[:16]}.json"
        path = out / "events" / name
        data = canonical_bytes(document)
        if len(data) > MAX_EVENT_FILE_BYTES:
            raise TargeterIndexError(f"event {event_id} file exceeds {MAX_EVENT_FILE_BYTES} bytes")
        file_sha256 = _sha256(data)
        if path.exists():
            if _sha256(path.read_bytes()) != file_sha256:
                raise TargeterIndexError(f"{path} exists with different content for the same inputs")
        else:
            _write_durable(path, data)
        event_entries[event_id] = {
            "file": f"events/{name}",
            "file_sha256": file_sha256,
            "input_sha256": input_sha256,
        }

    index = {
        "version": INDEX_VERSION,
        "code_revision": code_revision,
        "archive": {"store_id": getattr(store, "store_id", None)},
        "runs": [
            {"run_id": run.run_id, "manifest_key": run.manifest_key, "manifest_sha256": run.manifest_sha256}
            for run in sorted(state.runs.values(), key=lambda item: item.run_id)
        ],
        "events": event_entries,
        "bundles": bundle_entries,
        "failures": state.failures,
    }
    _write_durable(out / "index.json", canonical_bytes(index))
    return index


class TargeterIndex:
    """Read side: rebuilds Universe API bodies from one committed index."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        data = (self.root / "index.json").read_bytes()
        if len(data) > MAX_INDEX_BYTES:
            raise TargeterIndexError("index.json exceeds its byte bound")
        self.index_sha256 = _sha256(data)
        self.index = json.loads(data)
        if self.index.get("version") != INDEX_VERSION:
            raise TargeterIndexError("unsupported targeter index version")
        self._cache: tuple[str, dict[str, Any]] | None = None

    def event_entry(self, bundle_id: str) -> dict[str, str]:
        """The bundle's committed event: its id, file, file hash and input hash."""
        event_id = self.index["bundles"][bundle_id]["event_id"]
        return {"event_id": event_id, **self.index["events"][event_id]}

    def _event(self, bundle_id: str) -> dict[str, Any]:
        entry = self.index["bundles"].get(bundle_id)
        if entry is None:
            raise KeyError(bundle_id)
        event = self.index["events"][entry["event_id"]]
        if self._cache is not None and self._cache[0] == event["file"]:
            return self._cache[1]
        path = (self.root / event["file"]).resolve()
        if self.root.resolve() not in path.parents:
            raise TargeterIndexError("event file escapes the index root")
        data = path.read_bytes()
        if _sha256(data) != event["file_sha256"]:
            raise TargeterIndexError(f"{event['file']} does not match index.json")
        document = json.loads(data)
        if document.get("version") != EVENT_FILE_VERSION or document["event_id"] != entry["event_id"]:
            raise TargeterIndexError(f"{event['file']} is not this event's file")
        self._cache = (event["file"], document)
        return document

    def history(self, bundle_id: str) -> list[dict[str, Any]]:
        return self._event(bundle_id)["bundles"][bundle_id]["history"]

    def selection_detail(self, run_id: str, bundle_id: str) -> dict[str, Any] | None:
        document = self._event(bundle_id)
        selection = document["bundles"][bundle_id]["selections"].get(run_id)
        if selection is None:
            return None
        record = {key: value for key, value in selection.items() if key != "context_sha256"}
        return {**record, "context": document["contexts"][selection["context_sha256"]]}

    def outcomes(self, bundle_id: str) -> dict[str, Any]:
        return self._event(bundle_id)["bundles"][bundle_id]["outcomes"]

    def retired_bundles(self) -> list[str]:
        return sorted(b for b, entry in self.index["bundles"].items() if entry["retired"])


class IndexedUniverse:
    """The `UniverseHTTP` call surface over a committed index."""

    def __init__(self, source: Path | TargeterIndex) -> None:
        self.index = source if isinstance(source, TargeterIndex) else TargeterIndex(source)

    def __call__(self, occurrence, bundle_id):
        from replay.preparation import SourceUnavailable

        try:
            return self.index.selection_detail(occurrence["run_id"], bundle_id)
        except KeyError as error:
            raise SourceUnavailable("bundle is absent from the targeter index") from error

    def outcomes(self, bundle_id):
        from replay.preparation import SourceUnavailable

        try:
            return self.index.outcomes(bundle_id)
        except KeyError as error:
            raise SourceUnavailable("bundle is absent from the targeter index") from error


class IndexedHistory:
    """`HistoryClient.resolve` over a committed index: same entry checks, no HTTP."""

    def __init__(self, source: Path | TargeterIndex) -> None:
        self.index = source if isinstance(source, TargeterIndex) else TargeterIndex(source)

    def resolve(self, job_id, request, config):
        from replay.jobs.stages import HistoryClient, StageFailure

        try:
            selections = self.index.history(request.bundle_id)
        except KeyError as error:
            raise StageFailure("bundle_history_invalid", "bundle is absent from the targeter index") from error
        history: list = []
        retirement = HistoryClient._collect(selections, request.bundle_id, history, set(), None)
        return HistoryClient._resolved(job_id, request, config, history, retirement)


def _parse_time(value: str | None) -> datetime | None:
    if value is None:
        return None
    from targeter.v2.models import parse_timestamp

    parsed = parse_timestamp(value)
    if parsed is None:
        raise argparse.ArgumentTypeError(f"invalid timestamp {value!r}")
    return parsed


def main(argv: Iterable[str] | None = None) -> int:
    from archive.storage.factory import build_store

    parser = argparse.ArgumentParser(prog="python -m replay.targeter_index")
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build", help="build an index from the run archive named by ARCHIVE_*")
    build.add_argument("out", type=Path)
    build.add_argument("--start")
    build.add_argument("--end")
    build.add_argument("--code-revision", default=os.environ.get("CODE_REVISION", "unknown"))
    args = parser.parse_args(list(argv) if argv is not None else None)
    store = build_store((args.out.resolve().parent,))
    index = build_index(
        store, args.out,
        start=_parse_time(args.start), end=_parse_time(args.end),
        code_revision=args.code_revision,
        log=lambda line: print(line, file=sys.stderr, flush=True),
    )
    print(json.dumps({
        "runs": len(index["runs"]), "events": len(index["events"]),
        "bundles": len(index["bundles"]), "failures": len(index["failures"]),
    }))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
