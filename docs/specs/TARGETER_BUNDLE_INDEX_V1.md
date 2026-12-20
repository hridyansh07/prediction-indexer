# Targeter bundle index

Status: **proposed**. Replaces the Universe server as replay's source of bundle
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
| Selection rows for each run | `universe.derive.projection.project_selected_bundles(report)` |
| Retirements | `universe.derive.projection.project_bundle_retirements(report)` |
| Selection `context` | `universe.ingest.sync._complete_context(origin_row)` |
| Venue events and markets | `universe.derive.market_projection.project_market_universe(report, catalog_events=…, catalog_markets=…)` over the run's manifest-owned catalogue NDJSON |
| Claims, cross-checked against the report | `universe.claims.claim_projection.project_claims(projection)`. A conflict fails the run (§4). |
| Outcomes | `universe.claims.outcomes.bundle_document(event, venue_events, venue_markets, recorded_claim_matches=…, execution_terms=…)` |
| Event ID | `universe.derive.event_identity.canonical_event_id(…)`. The ordinal is allocated in run order, starting at 0, as `resolve_market_projection` does. |
| Execution terms | `universe.derive.execution_terms.target_record_terms`, folded into per-market change points with the rule the Universe read path applies. That fold moves into one pure function shared by both. |

The outcomes use the projection rows of the bundle's **latest complete
occurrence**. That is the same rows Universe's read path would have stored.
`recorded_claim_matches` compares against the claims the index recorded for the
same `(venue, market, claim_key)` in earlier runs, as the `market_claims` table did.

## 2. Layout

```
OUT/
  index.json                            commit marker, written last
  bundles/<bundle_id>/history.json      selection summaries, ordered by run_id
  bundles/<bundle_id>/selections/<run_id>.json
  bundles/<bundle_id>/outcomes.json
```

- **Response shapes:** `history.json` holds the `selections` list exactly as
  `/v1/bundles/{id}/history?sort=selected` returned it, with `next_cursor: null`.
  Each `selections/<run_id>.json` is exactly the `/v1/runs/{run}/selections/{bundle}`
  body. `outcomes.json` is exactly the `/v1/bundles/{id}/outcomes` body.
- **`index.json`:** carries `{"version": 1, "code_revision", "archive": {store_id},
  "runs": [{run_id, manifest_key, manifest_sha256}], "bundles": [{bundle_id,
  retired}], "failures": [{run_id, reason}]}`. The file SHA-256 of each bundle
  file is listed beside its path.
- **Writing:** the build writes into a temporary sibling directory. Each file is
  fsynced, then the directory is renamed into place, and `index.json` is written
  and fsynced last. An index is immutable. A rebuild writes a new `OUT`.

## 3. Consumption

- **Preparation sources:** `replay.preparation_sources.IndexedUniverse(OUT)` loads
  `index.json`, verifies the hash of each file it opens, and implements the
  `UniverseHTTP` call surface. Calling it with `(occurrence, bundle_id)` returns
  the selection detail; `outcomes(bundle_id)` returns the outcomes.
  `IndexedHistory(OUT)` implements `HistoryClient.resolve`, and
  `retired_bundles(OUT)` lists the retired bundles.
- **Validation:** replay's validators (`validate_detail`, `validate_document`,
  `HistoryClient._selection`, `resolve_occurrences`) run on file content
  unchanged.
- **CLI and corpus:** `replay.prepare_context` gains `--index OUT`, which is
  mutually exclusive with `UNIVERSE_BASE_URL`. A corpus spec may name
  `"targeter_index": OUT` instead of `"universe_base_url"`. The corpus key binds
  the index's `index.json` SHA-256.

## 4. Limits and failure

- **Report limit:** a decoded selection report may be up to 512 MiB, up from
  128 MiB. US-league reports are 200–330 MB until pairwise relationships are
  compacted (§5).
- **Outcome-space limit:** an outcome space may hold up to 4,096 outcomes, in both
  `bundle_document` and `replay.outcome_model`. A full NBA spread and total ladder
  compiles 1,191.
- **Failed runs:** a run that fails projection, claim verification or a bound is
  recorded in `failures` with its reason, and contributes nothing. A bundle whose
  origin run failed has no files. Nothing is skipped silently, and nothing is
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
  bundle's `history.json`, selection detail and `outcomes.json` must equal the
  Universe API bodies byte for byte.
- **League bundles:** a points-game bundle builds outcomes whose claims reproduce
  the report's recorded cross-venue relations.
- **Failure cases:** an over-bound report, a claim conflict, a missing sidecar
  and a tampered file each fail visibly.
- **End to end:** `prepare_context --index` prepares one bundle from an index
  built from a small hand-made archive.
