# Targeter bundle index

Status: **implemented**: the index (`replay/targeter_index.py`), `prepare_context --index`,
`replay.bench prepare --index` and the corpus runner's `targeter_index`. Replaces the Universe server as replay's source of bundle
context. Extends [STRATEGY_PREPARATION_V1.md](../STRATEGY_PREPARATION_V1.md) and the
[corpus runner](../../replay/corpus/README.md). Reuses
[universe](../../universe/README.md) derivation code as a library.

## 0. Why

Replay preparation reads four Universe documents per bundle: the retired-bundle
list, the bundle's selection history, one selection detail per occurrence, and the
bundle's outcomes. The Universe server is retired, and backtests run occasionally,
so nothing needs to stay running. Every one of those documents is a deterministic
function of committed Targeter runs. This spec writes them once, as files, from the
run archive, using Universe's own pure derivation functions. It adds no new
semantics.

## 1. Build

```
python -m replay.targeter_index build OUT [--start ISO] [--end ISO]
```

The input is the run archive named by the usual `ARCHIVE_BACKEND` / `ARCHIVE_ROOT`
environment. A local copy needs its `.objectmeta/` sidecars. Every object is read
through the verified archive path Universe sync uses (`verify_metadata_objects`,
`read_verified_json`, `ArchivedObjectByteStreamer`). The build processes complete
runs oldest first, decodes one report at a time, and keeps per-bundle state:

| Output | Derived with (unchanged) |
|---|---|
| Verified run reads, selection rows, retirements, market projection, execution terms | `UniverseSync._verified_run(key)`, which reads no database |
| Occurrence and retirement contexts | `universe.store.records._occurrence` / `_retirement` over `_complete_context`. Retained and retired rows resolve their origin context from the index's own state, with the checks of `_resolve_origin_context`. |
| Claims, cross-checked against the report | `universe.claims.claim_projection.project_claims(projection)`. A conflict fails the run (§4). |
| Event ID | `universe.derive.event_identity.resolve_market_projection`, against an in-memory table of the aliases and identity ordinals seen so far |
| Outcomes | `universe.claims.outcomes.bundle_document(event, venue_events, venue_markets, …)` |

- **Stored-row merges:** outcomes use Universe's own rules. The umbrella event
  keeps its first-seen activation and participants. Venue events and markets
  carry the newest run's values, across every run that saw the event.
- **Claim matching:** `recorded_claim_matches` compares against every claim
  recorded for the same `(venue, market, claim_key)`. A claim ID is only
  comparable within one space shape: outcome keys are ranks in the listed ladder,
  so one new line changes every ID. When no recorded claim uses the compiled
  shape (a market that closed before the ladder grew), the market matches only if
  its meaning is unchanged in every recording run: participants, venue event,
  class, type, scope, title, parameters, tokens and labels. Otherwise it stays
  `CLAIM_CONFLICT`. Universe's own store keeps the stricter ID-only rule.
- **Execution terms:** these follow the read path's change-point fold over the
  bundle's selected markets.
- **League fields:** venue-event rows keep their league fields in memory, so
  points-game outcomes compile the targeter's space.

## 2. Layout: one file per event

```
OUT/
  index.json                                   commit marker, written last
  events/<event_id>.<input_sha256[:16]>.json   one file per event version
```

- **Event files:** each event file holds everything replay asks for about that
  event, in this shape: `{"version": 1, "event_id", "input_sha256", "contexts":
  {<sha256>: context}, "bundles": {<bundle_id>: {"history": [...],
  "selections": {<run_id>: detail-without-context + "context_sha256"},
  "outcomes": {...}}}}`.
- **Contexts:** each distinct context is stored once, keyed by its SHA-256.
  Repeated complete occurrences carry the same context.
- **Rebuilt bodies:** the reader rebuilds each body exactly as the Universe API
  returned it.
  - `history` is the `/v1/bundles/{id}/history?sort=selected` `selections` list.
  - A selection detail is the `/v1/runs/{run}/selections/{bundle}` body.
  - `outcomes` is the `/v1/bundles/{id}/outcomes` body.
- **Input hash:** `input_sha256` hashes what the event was derived from:
  - the derivation version and the event ID;
  - every run that saw the event or retired one of its bundles, as `run_id` and
    manifest SHA-256. The manifest binds the SHA-256 of every object the run
    committed.
  It does not hash the result.
- **Incremental builds:**
  - **Unchanged events:** an event whose input hash matches an existing file is
    not rederived or rewritten.
  - **Changed events:** a new input writes a new file name. No file is ever
    overwritten.
  - **Pruning:** files no longer named by `index.json` may be pruned after the
    new index commits.
- **`index.json`:** carries `{"version": 1, "code_revision", "archive":
  {store_id}, "runs": [{run_id, manifest_key, manifest_sha256}], "events":
  {<event_id>: {file, file_sha256, input_sha256}}, "bundles": {<bundle_id>:
  {event_id, retired}}, "failures": [{run_id, reason}]}`.
- **Writing:**
  - **Event files:** each new event file is written to a temporary name,
    fsynced, renamed, and its directory fsynced.
  - **`index.json`:** written and fsynced last.

## 3. Consumption

- **Preparation sources:**
  - `replay.targeter_index.IndexedUniverse(OUT)` loads `index.json` and
    resolves `bundle_id` → event file. It verifies the event file's hash on open
    and implements the `UniverseHTTP` call surface. Calling it with
    `(occurrence, bundle_id)` returns the selection detail; `outcomes(bundle_id)`
    returns the outcomes.
  - `IndexedHistory(OUT)` implements `HistoryClient.resolve`, and
    `TargeterIndex(OUT).retired_bundles()` lists the retired bundles.
- **Validation:** replay's validators (`validate_detail`, `validate_document`,
  `HistoryClient._selection`, `resolve_occurrences`) run on the rebuilt bodies
  unchanged.
- Prepared v3 contexts omit `relationships` after validation. Event files retain the full list.
- **CLI and corpus:**
  - `replay.prepare_context` and `replay.bench prepare` take `--index OUT`, which
    is mutually exclusive with `UNIVERSE_BASE_URL`.
  - A corpus spec may name `"targeter_index": OUT` instead of
    `"universe_base_url"`. The corpus key binds each event's `input_sha256`. A
    rebuilt index then only changes results for events whose inputs changed, so
    unchanged events keep their committed corpus results. Each bundle is therefore
    committed under its own key, the SHA-256 of the spec's corpus key and its
    event's `input_sha256` ([corpus README](../../replay/corpus/README.md)).

## 4. Limits and failure

- **Report limit:** a decoded selection report may be up to 512 MiB, up from
  128 MiB. US-league reports are 200–330 MB until pairwise relationships are
  compacted (§5).
- **Outcome-space limit:** an outcome space may hold up to 4,096 outcomes, in both
  `bundle_document` and `replay.outcome_model`. A full NBA spread and total ladder
  compiles 1,191.
- **Failed runs:** a run that fails projection, claim verification or a bound is
  recorded in `failures` with its reason, and contributes nothing. A bundle whose
  origin run failed is absent from its event file. Nothing is skipped silently, and nothing is
  guessed.
- **Conflicts:** if two runs disagree on a bundle's event identity or retirement,
  that bundle fails. The rule matches `BundleEventConflict` and incoherent
  retirement in replay.

## 5. Out of scope

- **Report compaction:** replacing the targeter report's pairwise relationships
  with one outcome set per market. That is a targeter report format change and
  gets its own spec.
- **Game state:** prepared game state is deferred.
- **Universe:** any change to the Universe server or its SQLite schema. Its ingest
  still refuses league runs.

## 6. Tests

- **Equivalence:** for pre-US runs, ingest into Universe and build an index. Each
  bundle's rebuilt history, selection detail and outcomes must equal the Universe
  API bodies byte for byte.
- **League bundles:** a points-game bundle builds outcomes whose claims reproduce
  the report's recorded cross-venue relations.
- **Incremental build:** building again over the same archive writes no file.
  Adding one run rewrites only the events that run touched.
- **Failure cases:** an over-bound report, a claim conflict, a missing sidecar
  and a tampered event file each fail visibly.
- **End to end:** `prepare_context --index` prepares one bundle from an index
  built from a small hand-made archive.
