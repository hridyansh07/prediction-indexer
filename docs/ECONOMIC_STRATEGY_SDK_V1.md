# Economic strategy SDK V1

Status: **implemented.** Outstanding retained-data and operational checks are
tracked in [`OPEN_WORK.md`](OPEN_WORK.md). The SDK includes:

- the SDK (`replay/economic_sdk/`);
- the same-venue complement on it (policies 1 and 2, §11);
- the market profile (`replay.strategies.market_profile:build`, §7);
- opt-in fill checks (§13), execution-delay probes (§15), and structural-strategy
  execution-realism policies (§16).

The document builds on the same-venue complement
strategy ([SAME_VENUE_COMPLEMENT_V1.md](../replay/strategies/same_venue_complement/SPEC.md)).

Every economic strategy needs the same machinery:

- turn cuts into time;
- keep detached book state;
- decide what to re-evaluate;
- stage same-timestamp cuts;
- split time at scope boundaries;
- account time per measured key;
- track episodes and slices;
- write bounded output;
- verify that output with an independent reader.

The SDK owns all of it. A strategy supplies only:

- the book data it needs;
- the baskets it evaluates;
- a pure function that turns book views into an observation.

The SDK also provides a standard **market profile**: per-book trading data points
describing how each market behaves on each venue, whether or not any strategy finds
an edge.

**Principle.** A strategy's result is its **episodes**. "No episodes", together
with **denominators**, is the complete negative result. Denominators record how
long each basket was measurable, and why it was not measurable otherwise.
Everything else is optional diagnostics or audit, and is off by default.

Out of scope:

- changes to the Replay stream wire, Risk, normalizers, preparation, the supervisor
  or the fee SDK;
- Universe claims and outcome masks (the context.json v2 work);
- the fee catalog;
- cross-bundle corpus orchestration (§10 lists only what it requires of this SDK).

## 1. Why: findings

All findings come from the local bench corpus: bundle
`bundle_e8a92effa246b9548571c907`, Procyon vs Galorys CS2. The window is
140 minutes, with 18 planned books and 2,008,580 stream entries. Each run was
beside `bundle_coverage`, which alone takes 55.2 s.

**The pre-SDK complement** had correct arithmetic and timing. Coverage still
reproduced its reference hashes (semantic `87cb094d…`, intervals `41be6ad8…`).
Every problem sat in the shared machinery:

| Finding | Measurement |
|---|---|
| Throughput | The attempt took 665 s, later 396.6 s, against 55 s for coverage alone. 77% of callback time went to recursive retained-size accounting. |
| Output volume | 372 MB for 2.3 hours of one match. `slices.ndjson` was 256 MB of its 512 MiB cap. |
| Placebo share | Placebo entities produced about 323 MB of the 372 MB: one 735-byte slice row per quote change during minutes-long placebo episodes. |
| Placebo meaning | In a single-event bundle, the cyclic neighbour is a sibling market of the same match. On Kalshi it paired NO on one team with YES on the other, which is the same outcome. As a null it carried no information. |
| Real signal | Nine Polymarket self-crossings (a token's bid above its ask) of 0.09–1.95 ms. Each was recorded as both a long and a short episode, and no label identified them. |

**The first SDK revision (80aa64c)** gave these results:

| Run | Result |
|---|---|
| Policy 1 compat | 179.6 s and 372.7 MB. Byte-identical to V1 (semantic `2d85b833…`). |
| Policy 2 with `time_shift` | **Failed.** `control_measurements` hit the 512 MiB cap at 55% of the stream. 1,369,515 of 1,384,680 control rows were skew-bucket flips: a time-shifted leg keeps its historical last-change time, so its skew bucket changed on almost every update. |
| Policy 2 with controls off | 98.8 s and 48.5 MB. Results were correct: nine Polymarket `SELF_CROSSED_LEG` intervals, and both verdicts absent. |
| Market profile | 84.5 s and 8.5 MB. |

In the V1 measurement file, the bloat came from:

- skew-bucket boundaries: 93% of rows;
- the experiment SHA and entity ID repeated in every row: about 40% of bytes;
- reason strings: 17 MB, including a Python `b'…'` repr bug;
- one entity per size × direction × real/placebo.

Placebo and control rows were the majority of every file. §§5 and 6 are the
response: denominators instead of a time series, skew that never splits time, and
controls that are opt-in and isolated.

## 2. Strategy interface

```python
from replay.economic_sdk import Strategy, factory

class SameVenueComplement(Strategy):
    def requirements(self, snapshot, policy) -> Requirements: ...
    def baskets(self, snapshot, policy, scope_index) -> tuple[Basket, ...]: ...
    def control_descriptor(self, basket, control, replacement, admission) -> dict: ...
    def evaluate(self, entity, views, context) -> Observation: ...

build = factory(SameVenueComplement)
```

`factory(StrategyClass)` builds one configured instance per supervisor context,
because fees and the snapshot are configured per run. A reader-only instance is
built from a manifest; it never sees fee configuration or filesystem paths.
Strategies write no files, track no time, and keep no state between callbacks.

**`requirements`** runs once, before any callback. Per book key it gives:

- the sides needed;
- the ticket sizes, in contracts;
- optional SDK view transforms. `kalshi_complement_ask` projects the other
  orientation's bids to asks at `P − p` (complement spec §4.2), and
  `kalshi_complement_bid` projects its asks to bids at `P − p`, for selling.

It may also request the market profile (§7). Requirements are static for the run.

**`baskets`** returns one `Basket` per measured key: a basket at one direction and
size. A basket carries:

- `descriptor`: strategy-owned JSON. Its digest is the entity identity, and its
  `legs` list corresponds to `legs` by index.
- `legs`: book keys.
- `order`: the strategy part of the close-order key.
- an optional `admission` status (`NOT_CAPTURED`, `UNSUPPORTED_SHAPE`,
  `UNSUPPORTED_SCALE`), with `admission_reasons`.
- `control_leg`, `peer_group`, and `peer_order`: which leg a control substitutes,
  and how cyclic-neighbour peers are chosen.
- optional `inputs`.

`inputs` declares, per leg, every `(source, size)` that `evaluate` reads. A source
is a side, a transform, `("crossed", None)` for the book's own bid-above-ask flag,
or `("best", None)` for the best quotes.

The SDK owns:

- the reverse map from book to entities;
- control construction (§6);
- entity identities;
- the scale admission of substituted legs;
- the denominators.

**`evaluate`** is a pure function of the entity and its detached `BookView`s; it
never sees a live `Book` or cut body. It returns an `Observation` with these
fields:

- `status`: an SDK status (`UNUSABLE`, `ONE_SIDED`, `DEPTH_LIMITED`,
  `DEPTH_SUFFICIENT`) or a declared diagnostic status.
- `reasons`: structured reasons, as canonical JSON object text. They are
  deduplicated into the reason table (§5).
- `value_class`: from the strategy's closed set. It is present exactly when the
  status is `DEPTH_SUFFICIENT`.
- `predicates`: the active episode kinds. These must equal the declared map from
  class to kinds, and the SDK rejects contradictions.
- `payload`: the strategy's values, written at episode open and at maximum.
- `quotes`: the consumed displayed quotes per leg. These define slice identity.
- `skew_legs`: the legs whose last-change times define skew. The default is all
  legs.
- `context_free`: an assertion that the result used only the declared inputs, not
  the time, sequence, or scope.

With `inputs` and `context_free`, an entity whose inputs are unchanged keeps its
observation and is not staged at all (§3). Fee assessment stays a strategy concern,
through the fee bridge. Fee-assessed observations hash the time and sequence into
their order identities, so they are never context-free.

Reader hooks let a strategy add its own checks:

- `open_facts` and `check_open` validate the payload schema and fee class;
- `check_quotes` re-walks consumed quotes against the gross;
- `summary_key` and the summary builders shape `summary.json`.

## 3. Book views

For every changed book key in a cut, the SDK takes these steps:

1. It learns from the cut which sides the operations touched, and the best price
   touched on each side. A snapshot or invalidation counts as touching every side.
2. It reuses a side unchanged when the side was not touched, or when every touched
   price is strictly worse than the deepest level the largest size consumed. Such
   an operation cannot change any fill, the best quote, or presence, so the side
   is neither read nor walked.
3. Otherwise it reads the side once (`Book.levels(side)`) and walks it once, for
   the union of sizes (`replay.economic_fills.walk`). The walk validates only the
   levels it touches. A bounded `levels(side, n)` read was measured and is slower:
   its selection is a Python-level heap, while the full read is a C sort.
4. It interns results. A re-walked fill or best quote equal to its predecessor
   keeps the predecessor's object, so input fingerprints are flat tuples compared
   by object identity.
5. It applies declared transforms. A transform is reused while its source fills
   are identical.
6. It stores a detached `BookView` holding:
   - validity and reason;
   - last-change time;
   - side presence;
   - best quotes;
   - the `crossed` flag;
   - per-size fills;
   - transformed fills.

Views are shared by every real and control entity that uses the book. They outlive
the callback and never reference decoder objects.

**Re-evaluation.** An entity on a changed book is staged unless all three of these
hold:

- its current observation is context-free;
- every object its declared inputs read is identical to its last evaluation;
- in layout 1 only, its skew bucket is unchanged.

A staged entity whose fingerprint still matches reuses its observation without
calling `evaluate`.

In layout 2, skipping economic evaluation does not skip live skew tracking
inside positive episodes. A skew-only change stages the cached observation with
the new skew, without another walk or evaluation, without splitting a slice, and
without counting a new `instantaneous_positive` observation. Same-time staging
still commits only the final skew. For a time-shift control, changes to its shifted
leg's live book refresh skew immediately; its economic inputs advance only at the
shift timer.

## 4. Runtime semantics

These rules move from the complement spec (§§3, 5, 7 there) into the SDK, and are
the contract for every strategy:

- the cut clock;
- same-time staging, where only the final state at a time is committed;
- prior-state boundary advancement;
- quiet scope entry;
- pre-start prologue cuts, which initialize state only;
- half-open, exact-nanosecond time;
- zero-length suppression;
- class time is charged only for positive-length intervals; a class flip at a
  quote-slice boundary never inserts a zero-duration class into episode or
  latency-qualified maps;
- `SCOPE_END` closure;
- censoring at run end;
- `instantaneous_positive` as a writer-attested diagnostic: a count of superseded
  positive same-time observations;
- latency-qualified entry time.

Complement-specific parts (pricing, fees, verdict wording) stay in the strategy.

**Skew** is the absolute spread of the skew legs' **live** last-change times. It is
always computed from the live views, so a time-shifted control leg, whose view
keeps its historical last-change time, cannot churn skew. In layout 2 skew never
splits time:

- it is recorded (`leg_skew_ns` and its bucket) at each episode open and each slice
  open;
- latency-qualified entry time is attributed to the skew bucket in force at each
  entry instant, inside positive slices only.

Layout 1 (complement policy 1) keeps skew as a measurement dimension, for byte
identity.

## 5. Output

Output **layout 2** is the SDK default. These are the files under the group's
output directory:

| File | Contents |
|---|---|
| `entities.json` | One record, `{scopes: [[{hash, descriptor}, …], …]}`. Per scope, the entities in close order. A row's `entity` is an index into its scope's list. |
| `reasons.json` | One record, `{reasons: [object, …]}`. Each distinct structured reason appears once, and rows reference reasons by index. |
| `denominators.ndjson` | One row per (scope, entity). |
| `episodes.ndjson` | One row per episode of a **real** entity. Always written. |
| `slices.ndjson` | Compact rows, only inside positive episodes. |
| `controls/<name>/…` | Only for enabled controls (§6). |
| `audit/measurements.ndjson`, `audit/slices.ndjson` | Only with `audit_intervals`. |
| `manifest.json`, `summary.json`, `content_receipt.json` | As before. |

**Denominator rows** have these fields:

- `scope` and `entity`;
- `status_ns`: exact nanoseconds per status (SDK statuses, admissions,
  diagnostics);
- `class_ns`: per value class within `DEPTH_SUFFICIENT`. It is present exactly when
  that status is.
- `reason_ns`: a list of `[status, [reason indexes], ns]` entries for observations
  that carry reasons. For example, unusable time is broken down by structured
  reason kind.

Durations are canonical decimal strings. Denominators are **writer-attested**. The
reader proves their internal arithmetic and their exact agreement with the
episodes. Proving each interval needs the audit.

**Episode rows** have these fields:

- `scope`, `entity`, and `episode_id`, where the ID is the SHA-256 of
  `[scope, entity hash, kind, start_ns]`;
- `kind`, `start_ns`, `end_ns`, `end_reason`, and `censored`;
- `opening_slice_survival_ns`, `viable_tiers`, and `qualified_ns` per tier;
- `qualified_by_skew_ns`: per tier, entry time by skew bucket;
- `class_ns`: time per value class within the episode;
- `qualifying_class_ns`: per tier, the class time inside slices that reach the tier;
- `open`: `value_class`, reasons, `leg_skew_ns`, `skew_bucket`, `values`, and
  `quotes`;
- `maxima`: per declared maximum field;
- `at_max`: `values` and `quotes` when the first maximum field was last raised.

Consumed quotes and the payload appear only at open and at maximum.

**Compact slice rows** have these fields:

- `episode_id`, `start_ns`, `end_ns`, `end_reason`, and `censored`;
- `leg_skew_ns` and `skew_bucket` at slice open.

A slice ends on any change to the consumed displayed quotes, or at its episode's
end.

**Row hygiene.** The experiment SHA, policy SHA, and version appear once, in the
manifest. Entities and reasons are table indexes. Reasons are never formatted from
`encoded()` bytes, and no field is always null.

**Audit.** `audit_intervals: true` restores the complete per-entity interval
partition:

- `audit/measurements.ndjson` holds `{scope, entity, start_ns, end_ns, status,
  reasons, value_class?}`, without skew splits;
- `audit/slices.ndjson` holds the compact slice fields plus `quotes` and `values`.

Both cover real entities only. The audit is off by default.

**Layout 1** is the frozen V1 wire, used only by complement policy 1. It is a
complete measurement partition with skew buckets, real and placebo rows mixed,
full slices, and `placebo_episodes.ndjson`. It is pinned byte for byte by
`replay/tests/fixtures/complement_v1_golden.json` (§11).

**Static metadata admission.** Before any stream callback or output `.open`
file/profile initialization, layout-2 construction runs
`replay.economic_sdk.entity_tables.preflight(strategy)`. It returns exact canonical
bytes per real/control `entities.json`, including wrappers, scope/row separators,
empty scopes, UTF-8 encoding and the final LF. Each table must fit the 512 MiB
`MAX_ENTITY_TABLE` limit; an oversized table names itself, its exact required
bytes and the limit in a construction error. The limit is separate from the
8 MiB `MAX_METADATA` that still bounds `reasons.json`, configurations, summaries
and manifests, because every scope repeats its descriptors and a long event
needs about 14–17 MB. Preflight and final streaming commit
share the row/chunk encoder and resolve one scope at a time, without a new global
descriptor cache. The final writer also verifies preflight length before rename.
Layout 1 has no entity table and preserves the frozen complement V1 behavior.

**Economic storage V1 (opt-in).** A layout-2 strategy may add the closed
`storage: {"version": 1, "economic": "zstd"}` object beside `policy` in its run
configuration. Omission preserves the legacy manifest version and every default
physical/logical byte. Explicit null, unknown fields/values, and layout-1 opt-in
are rejected. Storage never enters economic policy or experiment identity.

With this selection, every economic evidence filename above (including
`probes.ndjson` when configured, controls, and audits) gains `.zst`.
`summary.json`, control summaries, `manifest.json`, and `content_receipt.json`
remain plain JSON; embedded market-profile files are unchanged. The logical
layout is still 2. Each owning strategy allocates a new closed stored-manifest
version: complement 3, cross-venue arbitrage 3, multi-market 2, and both
implication covers 2. It requires the same `storage` object and maps **physical**
filenames to `{logical: {sha256, byte_length, records}, stored: {sha256,
byte_length}}`; embedded profile entries keep their legacy identities. Old
manifest schemas stay closed and readable.

The shared `encoder` writes one dictionary-free, checksummed level-3 frame per
file. Bounded streaming preserves exact canonical JSON bytes, ordering and LF,
including empty streams. The writer seals/fsyncs its newly owned plaintext spool,
streams and fsyncs `<logical>.zst.open`, checks logical identity, renames the
frame, fsyncs its directory, then removes **only its own spool** and fsyncs again.
Only after all frames and independent semantic validation succeed are summaries,
manifest and receipt published. A failed frame never authorizes removal of a
pre-existing artifact. Success leaves exactly one representation and no staging.

Readers select from the validated manifest and bind storage intent to the run
configuration in both strict completed and post-SUCCESS byte readers. They reject
duplicates, missing files, staging leftovers, unknown paths and symlinks; verify
stored and logical hashes/lengths/counts; and reject corrupt, truncated,
concatenated or trailing frames/bytes without decoded temporary files. Ordinary
streams keep 2,000,000 records, 512 MiB logical bytes, and 64 KiB including LF per
line. Entity tables keep their separate one-record 512 MiB document path and exact
early preflight; reasons keep the one-record 8 MiB path. Transition/levels bounds
do not apply. Summaries are independently recomputed with the same semantics.

Physical manifests and `content_receipt.semantic_sha256` (the whole manifest
digest) intentionally differ by storage. Corpus physical receipts keep schema 1;
corpus keys still bind source commit and complete group configuration. No old
output is migrated. Future runs using
`configs/corpus/execution-realism.example.json` select this opt-in on `complement`,
`cross`, `multi`, `cover_same`, and `cover_cross`; its standalone `profile` group
keeps its independent profile storage block.

A strategy may represent a statically rejected, size-independent basket with a
null size in its own descriptor and a deterministic numeric ordering sentinel.
Admission bypasses evaluation and declared input compilation; it still receives
one full scoped denominator. The strategy reader/summary must make this contract
explicit. Cross-venue format 2 uses null rejection rows; existing complement rows
and default numeric summary sorting are unchanged.

**Independent reader.** The layout-2 reader is `aggregate_reader`. It re-resolves
every entity from the manifest's policy and the snapshot, then checks the
following:

- The entity and reason tables round-trip exactly.
- Every scoped entity has one denominator row. Status time sums exactly to the
  scope length, class time sums to `DEPTH_SUFFICIENT` time, and reason time stays
  within its status.
- Episodes follow a closed schema, stay in bounds, follow close order and do not
  overlap. End reasons are consistent with scope and run ends.
- For every key and kind, the episode lifetimes per class equal the denominators'
  class time for that kind. So every episode lies inside `DEPTH_SUFFICIENT` time,
  and none is missing.
- Slices partition their episodes. Opening survival, tiers and `Q` recompute.
  Skew-attributed entry time sums to `Q`, and skew buckets match `leg_skew_ns`.
- With the audit:
  - the partition recomputes the denominators exactly;
  - its maximal predicate runs and their end reasons equal the episodes;
  - audit slices equal the compact slices;
  - first-slice values and quotes equal the episode's open.
- Strategy hooks check payloads and re-walk quotes.
- The summary and verdicts are recomputed from denominators and episodes.

The layout-1 reader (`reader`) keeps the V1 checks unchanged.

**Post-SUCCESS reading (S6b).** The writer's full independent semantic validation
still gates terminal ACK. Bench then calls
`replay.economic_sdk.completed_reader.read_completed(run_directory, group,
reader=configured_reader)`: for the seven shipped readers it verifies supervisor,
snapshot, policy and receipt bindings, manifest/summary digests, and every file's
SHA-256 and length from disk. Framed files bind their stored bytes without a new
decode. Metadata must retain the writer's physical JSON encoding, and control
summaries bind to the top-level summary. It returns the same
`{receipt, manifest, summary}`; neither output bytes nor retained-state accounting
changes. Unknown/custom readers retain their original call.

Passing `deep=True` calls the configured reader unchanged, including its full
semantic validation and original failures. Package readers themselves remain
unchanged. Corpus deep audits reconstruct their original environment; see
[`replay/corpus/README.md`](../replay/corpus/README.md).

## 6. Controls

Controls are **opt-in**. The default policy has `controls: []`.

| Control | Construction | Measures |
|---|---|---|
| `time_shift` | The control leg is replaced by the same leg's committed view `Δ` earlier. There is one control per shift, named `time_shift_<Δ>`. | How often stale quotes alone produce a positive: the staleness null from the partition-sum spec §6. |
| `cyclic_neighbor` | The control leg comes from the next supported basket in the same peer group, in cyclic order. | A broken-pair diagnostic only. In a single-event bundle it pairs related markets, and it must not be read as a null. |

Isolation rules:

- An enabled control writes only under `controls/<name>/`. By default that is
  `entities.json`, `denominators.ndjson`, and `summary.json`.
- It adds `episodes.ndjson` with `controls_episodes: true`, and `slices.ndjson` with
  `controls_slices: true`, which requires episodes. Without `controls_episodes`,
  control entities track no episodes at all.
- Control rows never appear in the real files, and controls never feed verdicts.
- Controls use the same `evaluate` and the same views.

`time_shift` mechanics:

- The SDK keeps one ring of committed views per shifted book, across all scopes.
- A ring entry is recorded at its exact commit time, even when nothing is staged.
- Each change is re-evaluated by a timer at `τ + Δ`. Timers run in time order
  with scope boundaries, and a timer at a cut's time joins that cut's stage.
- Before any history exists at `t − Δ`, the shifted leg is a `not_initialized`
  view, so the control measures `UNUSABLE`.
- Ring memory charges each shared fill once, by reference count. Exceeding
  `time_shift_ring_entries` fails the attempt.
- Skew uses the live legs (§4).

## 7. Market profile

`replay.strategies.market_profile:build` runs beside any strategy and needs no fee
configuration. Its closed configuration is
`{version, snapshot_directory, snapshot_sha256, policy}` with optional standalone
`storage: {version: 1, profile: "zstd"}` for policy 2 only. Omission keeps the old
bytes and manifests 1/2; opt-in selects closed manifest/layout 3 and replaces only
`profile.ndjson` with exact NDJSON in one checksummed, dictionary-free level-3
Zstandard frame. It retains profile's 2,000,000-row, 512 MiB logical and 64 KiB
line bounds. Storage is outside policy and experiment identity, but changes the
whole-manifest digest and receipt `semantic_sha256`. Strict and post-SUCCESS readers
bind the selected representation to configured intent. See
[the storage contract](specs/MARKET_PROFILE_V2.md#11-standalone-profile-storage-v1-implemented-extension).
It can instead run inside
an SDK strategy through `Requirements.profile`; complement policy 2 exposes this as
`"profile": null | <profile policy>`. It records no economic judgement.

**Gating.** `policy.groups` selects any of `activity`, `depth`,
`pair_consistency`, `quote_stability`, `self_crossing`, and `top_of_book`. `state`
is always on. A disabled group does no work; without `depth`, the collector reads
best quotes only.

**Profile policy** (closed):

- `version`;
- `bucket_ns`;
- `groups`;
- `sizes_contracts`;
- `tick_atoms`, a tick in price atoms for every planned venue;
- `depth_ticks`;
- `survival_edges_ns`.

**Files.**

- `profile.ndjson` has one row per (scope, book, bucket). Buckets are aligned to
  multiples of `bucket_ns` in visible time, then clipped to scope boundaries.
- `incidents.ndjson` holds self-crossing incidents.
- `pair_profile.ndjson` has one row per (scope, member pair, bucket).

Rows carry:

- the snapshot SHA, experiment SHA, bundle ID, scope and scope run ID;
- the native key, venue and member `market_id`;
- the scales and tick.

**Groups.** Every duration is in exact nanoseconds. Prices are integers in plan
price atoms. Means are exact time integrals (`*_ns`) plus their denominators, and
these integrals may exceed 64 bits.

| Group | Data points |
|---|---|
| state | `usable_ns`, `not_initialized_ns`, `unusable_ns` (with a breakdown by reason kind), `bid_empty_ns`, `ask_empty_ns`, `both_empty_ns`, `two_sided_ns` |
| top_of_book | Open and close quotes; an exact spread histogram, with time-weighted p50/p90 and the spread integral; the integral of bid + ask; top quantity integrals |
| depth | Per side: displayed quantity within each `depth_ticks` band (integral). Per size: filled and depth-limited time, and the integral of the absolute VWAP-versus-best cost |
| activity | Transitions, snapshots, operations, invalidations by reason; trades by coverage's dispositions; traded quantity; signed `2·price − (bid + ask)` against the prevailing book; trades without a mid; trades at mismatched scales; aggressor counts |
| quote_stability | Best-price survival histograms over fixed edges. A survival that started before scope entry, or was cut by scope end, counts as `censored` |
| self_crossing | `crossed_ns` and `locked_ns`. Incidents are maximal intervals with bid ≥ ask, recording start, end, maximum cross and the quotes at maximum |
| pair_consistency | For PM token pairs and Kalshi outcome/complement pairs: signed and absolute deviation integrals of the bid sum and ask sum from one unit, and time on the wrong side of one unit |

**Kalshi.** Asks are the counterpart's bids projected to `P − p`, with rows labelled
`ask_source: "projected"`. A projected ask has the counterpart bid's depth and
slippage, so it needs no extra walk.

**Speed.**

- Per (book, side), the collector keeps the best quote, depth bands, slippages, and
  a horizon. The horizon is the worst price any band or walked fill depends on.
- Only touched sides are recomputed. A touched price strictly beyond the horizon
  leaves a side unchanged.
- Embedded, the collector reuses the economic group's walked fills when they cover
  its sizes.

**Reader checks.** `profile_reader` checks:

- identities and bucket alignment;
- a complete per-book partition;
- the state partition;
- the histogram time, integral and quantiles;
- that crossed and locked time equals the histogram's negative and zero spreads;
- that incident time equals crossed plus locked time;
- the depth time partitions;
- the trade and aggressor partitions;
- close order.

**Policy version 2.** The standalone profile also accepts policy `version: 2`, with the
same closed fields, whose `groups` may add `availability`, `levels` and `transitions`
([`docs/specs/MARKET_PROFILE_V2.md`](specs/MARKET_PROFILE_V2.md)). An embedded profile
(`Requirements.profile`) that requests any of them fails at construction, and a
version-1 policy is unchanged. Files follow the policy (`availability.ndjson`,
`transitions.ndjson.zst` and `levels.ndjson.zst` beyond the three above) and the manifest
`version` is 2.

| Group | Data points |
|---|---|
| availability | Book, member and bundle intervals from the interval engine shared with `bundle_coverage`; `availability.ndjson` is byte-identical to coverage's `intervals.ndjson`, and the summary's `availability_durations` equals its `durations`. The reader adds that a book's usable time equals the sum of its profile rows' `usable_ns` |
| transitions | `top` rows (best quotes and validity after the cut, written only when `(bid, ask, validity)` changes or on a snapshot or invalidation) and `trade` rows (one per non-duplicate observed trade). Kalshi is written only as its Yes (`outcome`) book, whose ask is projected from the `complement` bid. Rows carry `cut`, `t_ns` and optional flat venue-time keys. One Zstandard frame |
| levels | Opt-in depth: `ladder` rows (the full ladder at scope entry and on every snapshot or invalidation) and `diff` rows (signed level changes per cut, in the Yes book's terms for Kalshi). One Zstandard frame |

The summary adds `transition_books` and `transition_scopes` (both files), `transition_rows`,
`transition_trades_skipped` (`scale_mismatch` and `unwritten_book`, derived from the
profile's `activity`, so `null` when `activity` is off) and `level_rows`. The `levels`
collector's level mirror is checked against the decoder on every cut and a mismatch
fails the run. The reader does not import the collector. It streams each file in two
passes (identities first, rows second), checks schemas, order, the opening row and
top chain per (scope, book), the ladder replay, agreement with the profile's activity
counts, bucket opens and state durations, and, with both files, that replaying
`levels` gives each book's latest `top`.

Research code reads the files with two iterators in
`replay.economic_sdk.profile_streams`. Each takes the path of the `.ndjson.zst` file
inside a completed output directory (its `manifest.json` and `summary.json` are read
beside it), verifies both identities through the shared codec, and writes no decoded
byte to disk.

```python
from replay.economic_sdk.profile_streams import iter_levels, iter_transitions

# top rows gain prev_bid/prev_ask and bid/ask_move_atoms and _move_ticks (ints or None)
for row in iter_transitions(out / "transitions.ndjson.zst"):
    if row["type"] == "top" and row["bid_move_ticks"]:
        print(row["t_ns"], row["book"], row["bid_move_ticks"])

# each levels row with the book's (bids, asks) after it: lists of (price, quantity) ints
for row, (bids, asks) in iter_levels(out / "levels.ndjson.zst"):
    depth = sum(q for _, q in bids[:3])
```

The standalone profile additionally supports `volatility`, requiring `transitions`
and its own closed policy block. It samples on a scope-relative clock and records
exact scale-4 doubled-mid and complete-set gap move statistics without new wire
retention boundaries. Its reader independently rebuilds every row and mask pair
from verified transitions and the prepared snapshot. Unknown masks remain visible;
prices needing rounding fail. See the [supplied volatility specification](specs/MARKET_VOLATILITY_V1.md)
and [implementation contract](specs/MARKET_VOLATILITY_V1_CONTRACT.md) for row shapes,
units and bounded state. Without the group, policy identities and output bytes
are unchanged. Retained five-bundle acceptance remains pending.

## 8. Retained-state bounds

Recursive size accounting is replaced by **count-based bounds**.

- **Costs.** Costs are closed-form functions of shapes (`replay.economic_sdk.bounds`)
  for views, observations, episodes, fingerprints, ring entries, denominators,
  reasons and snapshot-shaped JSON. A unit test proves each formula is at least a
  real recursive `sys.getsizeof` traversal of representative maximal states.
- **Hard caps.**
  - 1,024 levels per consumed slice;
  - entities × kinds open episodes;
  - 100,000 skew changes per open slice;
  - ring entries per book, from policy.
  - the 1 GiB detached-state limit;
  - the 512 MiB `entities.json` limit (§5) and the 8 MiB limit on the other
    one-record tables and documents;
  - the file, line and row limits of the complement spec.

  Exceeding any cap fails the attempt. Nothing is truncated.

## 9. Performance

**Requirements** on the bench corpus, beside coverage:

- every economic and profile group finishes in at most 81.2 s, which is 1.2 × 55.2 s
  plus 15 s;
- complement policy 2 default output is under 5 MB;
- control output with `time_shift` aggregates is under 5 MB.

**Measured on the bench corpus** (bundle `bundle_e8a92effa246b9548571c907`, 2,008,580
stream entries). Each run is one supervisor attempt beside `bundle_coverage`, on the
commit that reads entity and reason tables as bounded single-record documents. The
table reader previously failed every layout-2 attempt at finish, because
`entities.json` (867,761 bytes) exceeded the 64 KiB row cap. In every run, coverage
reproduced semantic `87cb094d…` and intervals `41be6ad8…`.

| Run (beside coverage) | Attempt s | Group output | Semantic SHA | Requirement |
|---|---|---|---|---|
| Coverage alone (reference) | 55.2 | — | `87cb094d…` | — |
| Complement policy 1 compat | 156.8 | 372.7 MB (audit layout) | `2d85b833…`, identical to V1 | byte-identical ✔ |
| Complement policy 2 default | 65.7 | 1.08 MB (`entities.json` 0.87 MB, denominators 0.18 MB, no episodes) | `e4281dc4…` | ≤ 81.2 s ✔, < 5 MB ✔ |
| Complement policy 2 + `time_shift` (1 s, 5 s) | 120.0 | 3.53 MB total, of which controls 2.42 MB | `51a69b90…` | completes ✔, controls < 5 MB ✔, ≤ 81.2 s ✘ |
| Market profile | 54.7 | 7.49 MB | `6ffead22…` | ≤ 81.2 s ✔ |

Policy 2 results on this fixture:

- both venues `INTRA_INSTRUMENT_GAPS_ABSENT_IN_FIXTURE`;
- Polymarket `SELF_CROSSED_LEG` time 8,033,078 ns at sizes 1 and 100, equal to V1's
  nine real crossings;
- Kalshi time only `GROSS_NONPOSITIVE`.

The profiled runs took 151.5 s (complement policy 2, 98.8 s profiled) and 105.4 s
(market profile, 51.1 s profiled). Top cumulative costs:

- **Complement:**
  - `_select` 29.0 s;
  - `views.build` 20.8 s;
  - `_evaluate` 20.6 s (1.25 M calls);
  - `_fingerprint` 11.8 s (8.92 M calls);
  - `walk` 8.5 s.
- **Market profile:**
  - `profile.cut` 30.8 s;
  - `_side` 15.1 s;
  - `walk` 8.6 s.

**Measures, by cost centre** (corpus profile of 80aa64c):

| Cost centre | Cumulative s | Measure |
|---|---|---|
| `views.build` | 35.8 | Untouched and beyond-depth sides are reused, unread |
| `read_side` | 23.1 | Untouched and beyond-depth sides are reused, unread |
| `walk` | 18.8 | Untouched and beyond-depth sides are reused, unwalked |
| `_evaluate` (4.79 M calls) | 35.0 | Unchanged inputs are never staged, and staged matches skip `evaluate` |
| `_fingerprint` (9.59 M calls) | 9.0 | Flat identity tuples: no rebuilt structures, no equality calls |
| skew staging | — | Layout 2 reuses cached observations for skew-only changes inside positive episodes |
| profile `_derive`, `walk` | 44.1, 29.5 | Per-side facts, horizon skips, shared economic walks |

**Synthetic dense tape** (150-level books, 8 sizes from 1 to 1,000 contracts, about
2,500 changes/s). These are relative figures only:

| Run | µs per cut |
|---|---|
| Policy 1 compat | ≈330, as at 80aa64c |
| Policy 2 default | ≈250, from ≈370 before these changes |
| Policy 2 + `time_shift` | ≈440, from ≈700 |
| Standalone profile | ≈146, from ≈178 |

**Profiling harness.** `replay/economic_sdk/profiling.py` wraps a factory with
cProfile around callbacks only. It dumps periodically and at finish, outside the
output directory.

**Skew correction recheck (2026-10-05).** The same 2,008,580-entry bench corpus was
run in fresh direct-supervisor attempts beside coverage. Two Docker images copied
the pre-fix `07a50c2` replay sources and the corrected sources onto the same
`prediction-complement-v1-local` runtime image (`b4ad5fca3b0f`); the Rust publisher
was unchanged. Redis 8.2 was dedicated, disposable, limited to 150 MB, and used
`noeviction`. Progress was sampled once per second using bounded `HMGET` fields.
The fixture context and derivative directories were mounted read-only.

| Run | Before fix s | After fix s | After-fix group output | Result |
|---|---:|---:|---:|---|
| Coverage alone | — | 53.2 | — | Reference hashes preserved |
| Complement policy 2 default | 65.9 | 71.2 | 1,080,827 bytes | ≤ 81.2 s; < 5 MB |
| Complement policy 2 + `time_shift` aggregates | 130.5 | 131.7 | 3,531,842 bytes; controls 2,424,864 bytes | Completes; controls < 5 MB; > 81.2 s before and after |
| Market profile | — | 64.1 | 7,487,727 bytes | ≤ 81.2 s; reference identity preserved |
| Complement policy 1 compat | — | 174.4 | 372,725,852 bytes | Byte-identical V1 semantic output |

Every run reached terminal entry 2,008,580 and passed the strict completed readers.
Coverage retained semantic `87cb094d…` and intervals `41be6ad8…`; the economic and
profile semantic identities remained `e4281dc4…`, `51a69b90…`, `6ffead22…`, and
`2d85b833…`. Default and control output files were byte-identical before and after,
apart from the run-bound content receipt. The profile retained coverage's 1,617
trade observations and the nine crossed Polymarket market intervals (18 native
token incident rows); locked-only intervals are separate diagnostics.

The paired default attempts correspond to about 30,479 and 28,210 entries/s,
including setup and finalization. This is a single paired measurement, not an
isolated estimate of the skew bookkeeping cost. The economic group trailed
coverage in 62 of 63 default progress samples and 115 of 117 control samples.
The existing control speed-target miss remains visible; no acceptance limit was
changed.

**Callback profile of the correction.** The SDK's cProfile wrapper measured
callbacks and `finish`, excluding the decoder, Redis transport, and supervisor.
Profiled default attempts took 160.8 s before and 165.6 s after; these are
instrumented timings, separate from the ordinary attempts above. Cumulative
function times include children and overlap; they must not be added together.

| Default cost centre | Before cumulative s | After cumulative s | Calls after |
|---|---:|---:|---:|
| SDK `_select` | 30.36 | 31.05 | 598,278 |
| `ViewBuilder.build` | 22.20 | 22.23 | 598,296 |
| SDK `_evaluate` | 21.99 | 21.85 | 1,252,278 |
| SDK `_fingerprint` (inside selection and evaluation) | 12.28 | 12.54 | 8,920,784 |
| `walk` (inside view construction) | 8.93 | 8.98 | 272,261 |
| Complement `evaluate` (inside SDK evaluation) | 8.70 | 8.66 | 1,251,934 |

The counts of view builds, walks, fingerprints, and strategy evaluations were
identical. No `_stage_skew` call was needed by the default corpus; its targeted
positive-cache case is covered by the failing-before-fix regressions. The new
`_retain_staged` helper took 0.74 s of self time and 1.89 s cumulatively over
1,252,278 calls, but most of that work was previously inline in `_stage`.
`_begin_stage` took 0.06 s of self time over 183,444 calls. Shared selection and
view construction remain the largest independent cost centres; the measurements
do not attribute the entire ordinary-run 5.3 s difference to the correction.

The corrected time-shift attempt took 336.4 s with instrumentation. Its main
costs were:

| Control cost centre | Cumulative s | Self s | Calls |
|---|---:|---:|---:|
| SDK `_stage` (includes evaluation and retention) | 133.43 | 4.15 | 925,017 |
| SDK `_evaluate` | 107.98 | 12.90 | 10,703,160 |
| SDK `_advance` (includes timer-driven staging) | 87.96 | 2.46 | 2,008,578 |
| SDK `_select` | 71.49 | 20.02 | 598,278 |
| SDK `_fingerprint` (inside selection and evaluation) | 36.65 | 26.94 | 26,366,124 |
| Complement `evaluate` (inside SDK evaluation) | 35.39 | 12.32 | 4,159,031 |
| SDK `_views` (live and delayed-view lookup) | 26.55 | 12.98 | 26,366,124 |
| `ViewBuilder.build` | 22.26 | 3.40 | 598,296 |
| `walk` (inside view construction) | 8.79 | 4.75 | 272,261 |

Controls kept exactly the default's view-build and walk counts. The larger cost
is repeated dependency/fingerprint checks, delayed-view lookup, and timer-driven
staging in the shared SDK; 10.70 million SDK evaluation checks resulted in 4.16
million actual strategy evaluations. Fingerprinting had the largest production
function self time. `_stage_skew` was not invoked with aggregate-only controls.
All three profiled outputs retained their ordinary-run semantic identities;
their strict provisional content readers and supervisor success readers passed,
with the wrapped factory's inner configuration and receipt bindings checked
separately.

Focused Linux verification against disposable Redis ran 139 tests: 138 passed;
`test_waiting_publisher_with_progressing_consumer_is_not_a_stall` failed its
supervisor deadline check and also failed on the pre-fix image. The two new skew
regressions and V1 golden checks passed. The earlier host run passed 126 tests
with 13 Redis-dependent tests skipped. Full root, Rust, and deployment gates were
not rerun for this Python runtime correction.

## 10. Requirements for corpus runs

- Output depends only on pins, snapshot, policy, requirements and code revision.
- Retries reproduce identical semantic hashes, with distinct receipts.
- A completed reader works per bundle without network access.
- Manifest, entity tables and profile rows carry enough identity to concatenate
  results across bundles:
  - snapshot SHA;
  - experiment SHA;
  - bundle ID;
  - scope run ID.

## 11. Complement policies and acceptance

**Policy 1** (compat) uses layout 1:

- full slices;
- the `cyclic_neighbor` placebo beside real rows;
- skew as a measurement dimension;
- V1 reason strings, including the `b'…'` formatting.

It must reproduce the committed V1 output byte for byte (semantic `2d85b833…`).
Offline, seven synthetic multi-venue tapes pin every file. The tapes cover pairs,
placebos, slices, scopes, prologue cuts, Limitless and partial fees. Their hashes
were recorded from the pre-SDK code.

**Policy 2** is the SDK default and uses layout 2. It adds these fields to policy 1's:

| Field | Meaning (default) |
|---|---|
| `controls` | A list of `{kind: "time_shift", shift_ns: [..]}` and/or `{kind: "cyclic_neighbor"}`. Default `[]`. |
| `controls_episodes` | Write control episodes. Default `false`. |
| `controls_slices` | Write control slices; requires `controls_episodes`. Default `false`. |
| `audit_intervals` | Write the full audit partition. Default `false`. |
| `time_shift_ring_entries` | Ring bound per shifted book. |
| `profile` | `null` or a profile policy (§7). |

The schema is closed, so every field is required.

Policy 2 semantics:

- **`SELF_CROSSED_LEG`.** A pair basket has this status when a leg's own best bid is
  strictly above its best ask (the view's `crossed` flag). The check comes after
  `UNUSABLE` and before `ONE_SIDED`, and its reasons name the legs. Kalshi books
  carry no native asks, so the profile reports Kalshi projected crosses instead.
- **Reasons.** Reasons are structured:
  - unusable legs: `{leg, validity, kind}`;
  - self-crossed legs: `{leg, kind: "self_crossed"}`;
  - fee bridge reasons: `{kind: "fee", detail}`;
  - unsupported shape: `{kind: "book_count", value}`.

  `DEPTH_LIMITED` carries no reason, and measurement fields are empty.
- **Verdict refinement.** In verdict rule 3, `X` is the `FEE_UNKNOWN` time inside
  real gross slices whose survival reaches the headline latency, at the headline
  size. This comes from the episodes' `qualifying_class_ns`. The full unknown total
  is reported as `fee_unknown_total_ns`.
- **`SKEW_ARTIFACT_LIKELY`.** This verdict label is set when positive gross slice
  time at the headline size, bucketed by skew at slice open, exists and lies
  entirely in buckets whose lower edge is ≥ 1 s. It does not change the verdict.
- **Summary.** Rows are per (venue, basket kind, direction, size), with no skew
  dimension:
  - status and class time;
  - episode and slice counts;
  - `Q` and gross `Q`, overall and by skew bucket;
  - quantiles;
  - censored counts;
  - qualifying unknown time;
  - gross slice time by skew.

  Each control has its own summary under `summary.controls[<name>]`, also written
  to `controls/<name>/summary.json`.

**Bench acceptance** (run locally after push). Coverage must keep semantic
`87cb094d…` and intervals `41be6ad8…`.

| Run, beside coverage | Required |
|---|---|
| Complement policy 1 compat | Byte-identical, semantic `2d85b833…` |
| Complement policy 2 default | ≤ 81.2 s; complement output < 5 MB; 9 crossings as `SELF_CROSSED_LEG`; both verdicts absent |
| Complement policy 2 + `time_shift` (aggregates) | Completes; control output < 5 MB |
| Market profile | ≤ 81.2 s; coverage's trade disposition totals; the 9 Polymarket incidents; one-sided onsets at about 12.1 and 64.5 minutes |

**Offline tests.** Beyond the complement list, the offline tests cover:

- the V1 golden files and retries;
- shared views;
- one walk per touched side, and none beyond consumed depth;
- the unchanged-fill evaluate skip;
- predicate and class-map contradictions;
- the consumed-level cap;
- denominators summing to the scope length;
- episodes contained in, and exactly covering, positive time;
- a reader rejecting an episode outside positive time;
- entity and reason table round-trip and tamper rejection;
- compact slices with mid-slice skew attribution;
- the audit partition reproducing V1's partition without skew splits;
- control files appearing only when enabled;
- `time_shift` at exact nanoseconds, its ring bound, and history without staging;
- live-leg control skew that never splits time;
- cyclic controls;
- `SELF_CROSSED_LEG`, the verdict refinement, and the skew artifact label;
- conservativeness of the count-based bounds;
- the profiling harness;
- profile partitions, histograms, incidents, Kalshi projection, coverage trade
  parity, group gating, >64-bit integrals, and reader rejection.

## 12. Open items

Outcome masks are available through `outcome_scope` and context.json version 2 or later
(`prepare` writes version 3);
see [OUTCOME_MASKS_V1.md](OUTCOME_MASKS_V1.md). Mask-dependent strategy manifests
must record `settlement_model: "normal_resolution_only"` and the outcomes provider.
Structural strategies remain a separate implementation.

- **Profile production values.** The bucket width and histogram edges are still to
  be chosen. Both are part of the profile policy hash.
- **Trade fields.** Confirm which venues fill `aggressor` in their normalized
  `TradeEvent` before relying on it.
- **Fee catalog.** A reviewed fee catalog and bindings remain the prerequisite for
  net economics (complement spec §12).
- **Coverage.** Porting `bundle_coverage` onto the SDK is optional, and it has not
  been done. If attempted, it must keep coverage's reference hashes.

## Native-scale strategy admission

`Strategy.native_scales` defaults to `False`. A strategy that handles native
price and quantity scales exactly may explicitly set it to `True`; `entities.resolve`
applies this opt-in to real baskets, substituted controls and independent reader
resolution. It changes no reconstruction scales. Complement policies keep their
existing admission and V1 bytes. The first consumer is
[CROSS_VENUE_ARBITRAGE_V1.md](../replay/strategies/cross_venue_arbitrage/SPEC.md).

The reusable `FeeBridge.assess_orders` exposes per-leg native economics and
`FeeEngine.assess_many` assessments without basket accounting. The existing
`assess` wrapper retains complement accounting and its legacy order identities.
`FeeEconomicsUnavailable` preserves the existing ValueError text for a native
notional that cannot fit its pinned Fee SDK quote scale; the cross-venue strategy
records that as FEE_UNKNOWN without rounding.

## 13. Fill checks

Status: **implemented in the SDK and the four structural fill strategies.**
Their individual specifications own the strategy policy versions. The SDK is proven
offline by a synthetic two-leg strategy in
`replay/tests/test_economic_sdk_fills.py`. Fill mode is an explicit opt-in;
without it every existing output, including complement policies 1 and 2 and
the V1 goldens, is byte-identical.

**Model.** The strategy's pure `evaluate` stays the cheap **trigger**: from best
prices it decides whether a tradeable opportunity exists, through the
predicates of one declared episode kind. The **strategy decides which fills
matter** by declaring sizings; the SDK supplies the mechanism and enforces the
declaration. When the trigger kind is active and the entity has no live fill,
the SDK prices the strategy's **governing** sizings with
`replay.economic_fills.walk_basket` against the ladders the views hold at that
committed instant. Each leg either **buys**, walking its asks upward, or
**sells**, walking its bids downward; a basket may mix the two. When every governing sizing is tradeable, **one fill**
opens; its recording sizings are priced at the same instant. The fill is never
re-walked or re-sized. It is not priced "throughout" the episode: that would
assume either no fill or infinite depth.

### Sizings

Each sizing has a unique `name`, a `role`, and exactly **one mode**:

- `target`: price a fixed quantity, `target_contracts`, and return what the book
  can serve (stop `target`, or `book_exhausted`/`level_cap` when it cannot);
- `edge`: walk while the value strictly increases and stop at the smallest step
  count that maximizes it (stop `edge`, `book_exhausted`, `level_cap` or
  `value_unknown`). Candidates are the step counts either side of each level
  boundary; when a candidate is not worth more than the best so far, the walk
  also prices the step right after the best and keeps climbing while that
  increases the value. An `edge` stop therefore always has
  `value(steps + 1) <= value(steps)`, even where fee rounding makes the value only
  nearly concave.

Every sizing returns the same result shape. Roles:

- **`governs`**: the fill opens, and lives, only while every governing sizing is
  tradeable. A governing `target` is tradeable only when the **full target is
  served** (`steps == target`), its value is a known positive integer, and no
  leg's best walked price is already at or above its kill price. A target the
  book cannot fully serve is not tradeable: a strategy that wants 1,000
  contracts gets no episode when 1,000 are not available. A governing `edge` is
  tradeable when it took steps, its value is positive, and no leg is at its kill
  price. The fill's **effective kill price** per leg is the lowest over the
  governing sizings, so the fill ends as soon as any governing sizing stops
  being worth taking.
- **`records`**: priced once when a fill opens and written to the episode
  **whatever its value**, including not positive or unknown, so optimizers can
  read payoff curves. It never opens, ends or blocks a fill. It carries its own
  kill prices when its value is positive, and `null` otherwise. Recording sizings
  are priced only when a fill opens.

At least one sizing governs; there are at most eight.

**No-fill reasons.** Trigger-positive time without a live fill takes a closed
reason from the governing sizings. A sizing is **short** when it is a target the
book cannot fully serve, or an edge walk that depth (not value) left at zero
steps. When several governing sizings fail for different reasons, the first
in this precedence wins:

1. `FILL_DEPTH_SHORT`: a governing sizing is short. This is a fact about the
   book, independent of value.
2. `FILL_VALUE_UNKNOWN`: a governing sizing took steps and its value is unknown.
   It could be positive, so it ranks above a known nonpositive value.
3. `FILL_NONPOSITIVE`: a governing value is at most zero, an edge found no
   positive first step, or a leg was already at its kill price.

### Kill prices, ending and reopening

- **Kill prices.** For each positive sizing, each leg gets a kill price: the
  single price at which trading that leg's whole fill quantity, with the other
  legs unchanged and fees recomputed by the strategy's value function, leaves
  the value not positive. A binary search over `[0, 10^price_scale]` finds it
  (`replay.economic_fills.kill_price`). An unknown value (`None`) counts as not
  positive.
  - A **bought** leg's value must fall as its price rises. Its kill price is the
    *lowest* such price, `null` when even the maximum keeps the value positive,
    and the result `k` satisfies "not positive at `k`, positive at `k − 1`".
  - A **sold** leg's value must rise with its price. Its kill price is the
    *highest* such price, `null` when even price 0 keeps the value positive,
    and the result `k` satisfies "not positive at `k`, positive at `k + 1`".

  Whatever the value does, the result has its property, which is what the
  reader checks. A governing sizing's leg is already at its kill price when its
  best walked level is at or above it (bought) or at or below it (sold). The
  fill's effective kill price per leg is the tightest over governing sizings:
  the lowest for a bought leg, the highest for a sold one.
- **Episode = fill lifetime.** A fill episode has exactly one slice; consumed
  quote changes never split it. Its opening survival is its duration, latency
  tiers are viable when the fill survived at least `L`, and `Q`, censoring and
  `SCOPE_END` keep their meaning.
- **Ending.** On every committed update of a live fill's leg books, the SDK makes
  one comparison per leg: the fill ends (`end_reason: "KILL_PRICE"`) at the first
  update where a leg's best price on its walked ladder has reached its effective
  kill price: a best ask (or Kalshi projected ask) at or above it for a bought
  leg, a best bid (or projected bid) at or below it for a sold leg. This check runs even
  when `evaluate` is skipped because its input fingerprint is unchanged: an
  entity with a live fill, or with trigger-positive time and no fill, is staged
  on every change to one of its leg books. Every other book change "just eats
  into the fill" and is ignored. The fill also ends when the trigger turns
  false: the predicate goes off (`PREDICATE_FALSE`) or the status leaves
  `DEPTH_SUFFICIENT` (the status is the end reason, for example `UNUSABLE`). The
  trigger check runs first, so a fill whose trigger and kill price fail at one
  instant ends as trigger-false. A dropped book (disconnected, gapped, reset or
  otherwise not usable) therefore ends the fill with the strategy's status for
  it, normally `UNUSABLE`, and every fill end records each leg's book as it
  ended (`end_books`, below), so the reason is visible without the book.
- **Reopening.** When a fill is killed and the trigger is still on, the SDK prices
  the governing sizings again at that same committed instant, against the same
  final views. When all are tradeable, the next episode opens at that time;
  otherwise the time goes to a no-fill reason.
- **Retrying.** While the trigger stays on without a fill, the governing sizings
  are priced again at each later committed update whose retained ladders
  changed; identical ladders give the identical result, so they are not
  re-walked.

**Timing.** A same-time stage is committed only when a greater time, a scope
boundary or the terminal arrives (§4), and every commit runs before the next
cut refreshes any view: `_flush_stage` is called on a later cut before its
books are re-read, in `_advance` before any boundary or timer at an earlier
time, and at the terminal. So `self.views` at commit is exactly the final state
at the staged time, and the fill is priced at commit, once per opened episode.
Same-time restaging therefore prices only the final state at that time,
deterministically, and a superseded intermediate is never priced.

### Opt-in surface

- **Policy** (closed, version 1, parsed by
  `replay.economic_sdk.fills.fill_policy(value, kind)` into `FillPolicy` with
  `FillSizing` entries):

  ```json
  {"version": 1, "step_contracts": "0.01", "max_levels": 64,
   "sizings": [{"name": "edge", "role": "governs", "edge": true},
               {"name": "t1000", "role": "records", "target_contracts": "1000"}]}
  ```

  Each sizing is `{name, role}` plus exactly one of `target_contracts` (a
  canonical decimal string, a whole number of steps) or `edge: true`. Names
  match `[A-Za-z0-9_.-]{1,64}` and are unique. `max_levels` (1 to 1,024) is a
  global bound on the levels any leg may consume. A strategy embeds this object
  in its own closed policy.
- **Experiment.** `Experiment.fills` is the `FillPolicy`; its `kind` is the one
  declared episode kind whose predicate triggers fills. V1 supports a single
  fill kind per strategy. Other declared kinds keep ordinary quote-slice
  episodes. Fill mode requires layout 2.
- **Views.** `BookRequirement.ladders` names the sides or transforms whose full
  best-first ladder the view retains in `BookView.ladders`, from the one full
  side read it already makes (§3). `kalshi_complement_ask` retains the
  projection of the bids to asks at `P − p`, and `kalshi_complement_bid` the
  projection of the asks to bids, each reused while its source ladder is the
  identical object. A side with a retained ladder is never reused merely
  because a touched price lies beyond consumed depth, and equal ladders keep
  the prior object. Without `ladders`, views are unchanged.
- **Strategy hooks** (used by both the runtime and the reader):
  - `fill_spec(entity) -> FillSpec(sources, units)`: per leg, the ladder it trades
    against (it buys from `"ask"` or `kalshi_complement_ask`, and sells into
    `"bid"` or `kalshi_complement_bid`) and its units, the atoms
    one basket step takes (the leg ratio times one step in that book's quantity
    atoms; `fills.step_atoms` converts exactly). It is static per entity, and
    each source must be a retained ladder of that leg's book.
  - `fill_value(entity, steps, legs, time) -> int | None`: the pure value of
    `steps` basket steps on per-leg `Fill` objects, including fees. `time` is the
    fill's open time, so a dated fee schedule can resolve. It depends only on
    these arguments, never on sequence or scope, because the reader recomputes it
    from the carried fill with the episode's `start_ns`.

### Output (layout 2)

A fill episode row has the ordinary episode fields plus a closed `fill`
object, so consumers never need the book again:

- `sources`, `units`;
- `results`, one per sizing in declared order, each with `name`, `role`, `mode`,
  `steps`, `stop`, `value` (signed, or `null`), per-leg `legs`
  (`{atoms, cost, taken, consumed}`), `before`, `after` and `impact_ppm` per leg,
  `beyond` per leg (the depth one more step would take: the levels left after
  the fill, best-first from `after`, each with its remaining displayed quantity,
  until they hold one step's units or the ladder ends, and at most
  `max_levels + 1` levels), `tradeable`, and `kill_prices` (per leg, or `null` for
  a sizing that is not positive);
- `kill_prices`: the effective per-leg kill prices, from governing sizings only;
- `kill_leg` and `kill_best`: the crossing leg and its best level at the
  crossing, present only when `end_reason` is `KILL_PRICE`;
- `end_books`: per leg, the book as the fill ended, for every end reason:
  `validity`, the book's reason `kind` (for example `connection_closed`; at most
  128 characters), `crossed` (self-crossed), and `best`, the best level of the
  walked ladder, `null` when that side is empty or the book is not usable.

`open.values` and `open.quotes` remain the trigger observation's values and
quotes at open; the single slice row is the compact slice of §5. Episode end
reasons add `KILL_PRICE`; trigger-false ends keep `PREDICATE_FALSE` or the
status; `SCOPE_END` and `RUN_END` (censored) are unchanged.

Denominator rows add `fill_ns`, a map from `FILL_LIVE`, `FILL_DEPTH_SHORT`,
`FILL_VALUE_UNKNOWN` and `FILL_NONPOSITIVE` to exact nanoseconds. It is present
exactly when the trigger kind's positive-class time is nonzero, and sums to it
exactly. Zero entries are never written.

### Reader

`aggregate_reader` additionally checks:

- the closed `fill` object, its spec against the strategy's `fill_spec`, and each
  result's name, role and mode against the declared sizings, in order;
- every sizing, governing or recording, from its own carried levels: taken
  prices equal consumed prices, strictly worse level by level (ascending for a
  bought leg, descending for a sold one), every level but the last
  fully taken, at most `max_levels`; taken quantity is `steps × units`; cost is
  `Σ p·q` of taken; `before` is the first consumed level; `after` is the
  remainder of a partly taken last level, or else `null` or a strictly worse
  level; `impact_ppm` recomputes from `before` and `after`; a target's stop is
  `target` exactly when it took the full target;
- each sizing's `beyond` from its own levels (closed, best-first from `after`,
  every level but the last needed for one step), and what one more step proves:
  after an `edge` stop it is servable within `max_levels` and, through
  `fill_value`, worth no more than the recorded value (zero for a zero-step walk);
  after a `book_exhausted` or `level_cap` stop it is not servable, and the label is
  `level_cap` exactly when depth past the cap would serve it;
- each value, through the strategy's `fill_value` at the episode's `start_ns`,
  and each kill price by its defining property (two value calls per leg);
- each `tradeable` flag, recomputed from steps, value, the target and the kill
  prices; that every governing sizing is tradeable; and that the effective kill
  prices are the per-leg minimum over governing sizings;
- that a `KILL_PRICE` end names a leg with a kill price and a best level that
  has reached it, and that the leg's `end_books` best is that level;
- that `end_books` has one closed entry per leg and only a usable book has a best
  level; the rest of `end_books` is writer-attested;
- that fill episodes have exactly one slice; tiers and `Q` recompute as for any
  episode;
- that per class, fill episode lifetimes lie inside the trigger kind's class
  time, that their sum equals `fill_ns.FILL_LIVE`, and that `fill_ns` sums
  exactly to trigger-positive time;
- with the audit, that every fill episode lies inside one maximal trigger run,
  ending at the run's end with its trigger-false reason, or inside it with
  `KILL_PRICE`.

**Writer-attested.** `fill_ns`, like every denominator, is writer-attested: the
reader proves its arithmetic and its agreement with the episodes, but no-fill
time carries no fill, so the split between `FILL_DEPTH_SHORT`,
`FILL_VALUE_UNKNOWN` and `FILL_NONPOSITIVE`, and the precedence that chose it,
cannot be re-proved without the ladders. Global edge optimality is
writer-attested: the reader proves the stop is a local maximum (one more step
is not worth more), which is the global maximum when the value is concave. A
`level_cap` label after a `beyond` truncated at `max_levels + 1` levels is
writer-attested too, because deeper depth is not carried.

### Bounds

Retained ladders count toward the view's levels, plus one container per
ladder (`bounds.view_cost`). A live fill is charged by `bounds.live_fill_cost`
(its `fill` object, including recording sizings, and kill prices) for its
episode's lifetime. Each open fill state is charged by
`bounds.fill_state_cost`. A fill object that would not fit the 64 KiB row line
fails the attempt at open. The conservativeness tests cover all three.

### Deferred and not implemented

- **Price-move sizings:** depth measured as price movement: stop before taking
  any price beyond X ppm of the leg's pre-fill best (worst taken price, not
  post-fill impact).
- **Controls.** Any control (`time_shift` or `cyclic_neighbor`) with fill checks
  is rejected at construction. A time-shifted leg would need its historical
  ladders in the ring, and control kill checks would run on delayed views.
- **Several fill kinds** per strategy.
- **Not wanted:** minimum order size or venue lot rules, trust or anchor checks
  (those live upstream), display work, and cross-route depth accounting. Fills
  measure apparent edge, not executable trades, so two routes that walk the same
  book side at the same time each keep the whole ladder; overlapping fills show
  an opportunity live on several markets at once.

## 14. Prepared game-state overlay

[GAME_STATE_SDK_V1.md](specs/GAME_STATE_SDK_V1.md) defines the implemented optional
second input for SDK layout 2. The runner prepares and pins one closed
`game_state.json` per event; the SDK loads it once without archive or network
access. `Requirements.game = GameRequirement(timers=...)` and basket input
`("game", None)` declare reading entities. `Context.game` holds the frozen
current `GameView`, or is null when no game policy exists.

Scope changes, fact releases and declared timers join `_advance` before books
at the same instant. Applied facts leave the queue; memo fingerprints carry the
revision. The current phase, score, most recent result and opaque source details
are observable only after release. Time-derived observations declare
`context_free=False`. Required unavailable inputs fail before book consumption
or output writers, with code `game_state_unavailable` and a structured reason.

An optional closed `policy.game` binds requiredness, input hash, release windows,
start mode and explicit per-game priors into the experiment identity. Its path
identifies the mounted file and does not enter that semantic identity. When the
block exists, manifests require `game_state: {sha256, windows, mode}`, and episode
`open`/`at_max` each require closed `game: {phase, segment, score, revision}`.
Independent readers check those bindings and phase consistency. Without the
block, persisted output remains unchanged, including the pinned complement and
cross-venue goldens. Layout 1 retains its closed legacy schemas.

## 15. Execution-delay probes

The optional mechanism in
[`EXECUTION_DELAY_V1.md`](specs/EXECUTION_DELAY_V1.md) extends fill checks with
delayed decisions and per-leg arrivals. Strategy rollout and production settings
remain outside this mechanism. The upstream
[offline migration contract](specs/UNIVERSE_MIGRATIONS_V1.md) governs storage:
execution terms start at Universe schema v8, with outcomes document version 2.
Snapshots are written at version 3; versions 1 and 2 still load, and outcomes-v1
compatibility is unchanged.

`FillPolicy.probes` is absent by default. When present, its closed version-1
policy names declared sizings, confirmation and arrival milliseconds, sequencing
modes and an explicit unknown-delay default for every traded venue. Its product
is at most 64. Millisecond policy values and the row fields `confirm_ms`,
`arrival_ms`, `venue_delay_ms` are JSON integers, rejecting booleans and floats.
The applied venue delay is never null. Quantities, prices, costs, signed values
and nanosecond times use canonical decimal strings.

The pure `Strategy.fill_delays(entity, time_ns)` default resolves the pinned
market terms through scope membership, including Polymarket token IDs and
Limitless subscription slugs. It returns per-leg nanoseconds or `None`, which
selects the policy default. Delays are exact whole milliseconds. Strategies may
override the hook with a pure implementation that the reader also calls.

The pure `Strategy.fill_exits(entity)` hook returns one `(book_key, ladder)`
per leg. The default reverses each entry source on `entity.legs[i]`, preserving
existing probe users. The four execution-realism strategies override it through
their shared policy helper: BUY excess exits into the acquired descriptor
book's native `bid`, not Kalshi's opposite-orientation entry source. Non-Kalshi
SELL exits keep the same-book reverse mapping; Kalshi SELL with probes fails
with `"probe exit unsupported for Kalshi sold leg"`. Bind requires each exit
plan and builder (`"probe exit book not planned"`) and retained ladder
(`"probe exit ladder not retained"`). The exit uses that book's committed usable
view at arrival. The independent reader checks exit prices against its scale.

`probes.ndjson` contains exactly one row per configured scenario per fill episode,
independently of episode closure. Confirmation zero uses the opening sizing's
walk, including a recording sizing that was not tradeable; a zero-step recording
sizing yields `empty` with no sent orders. Later confirmations require the fill
to remain live and the selected sizing to be tradeable. A decision fixes each
leg's quantity and worst accepted price. Arrivals take better prices, cancel
unfilled remainders, and retain the best atoms for the matched quantity: lowest
purchase prices or highest sale prices. Gross excess loss is purchase cost less
exit sale proceeds for a bought leg, including full cost for unexited atoms.
For a sold leg it is actual exit repurchase cost plus uncovered atoms charged
at unit payout (`10**price_scale`), less original excess sale proceeds. It is
signed; unwind fees are excluded. Exit walks retain and take at most
`max_levels` levels, treating any further quantity as a shortfall without
failing the attempt. Entry walks still fail if their frozen limit requires
more than `max_levels` levels. Actual exits alone enter `exit_consumed` and
`exit_proceeds`; no row schema changes.

The pure `Strategy.fill_loss(entity, native_losses, time_ns)` hook converts the
signed per-leg native gross losses into the same monetary unit and scale as
`fill_value`. Every tuple entry retains its leg's `price_scale + quantity_scale`
until this conversion; per-leg output costs and exit proceeds stay native.
There is no inferred default: a missing conversion hook, unavailable valuation,
or non-integer result fails visibly. Runtime and independent reader both call
the hook at decision time. Cross-venue and implication strategies apply their
pinned parity valuation and convert each leg to scale-36 research dollars;
same-venue multi-market converts the set's common quote asset to scale 36.
This corrects the original raw-native sum, which could not be subtracted from
the scale-36 matched value. Previously emitted incorrect sums fail the corrected
reader's arithmetic check. Probe row shapes and output without probes are unchanged.

The closed leg object adds `usable` evidence: true or false for an arrived leg,
null for an unsent or censored leg. Unsent zero-quantity legs carry zero fill and
unwind amounts with empty walks. `not_confirmed` has a null decision, no legs and
null aggregate metrics. `decision_untradeable` carries the decision but no legs
or aggregate metrics. A censored scenario keeps completed arrival walks, leaves
unresolved walks and all unwind/aggregate metrics null, and makes no empty-fill
claim. An arrival at or after the original decision scope's end is censored,
including an internal scope boundary. Censoring precedes unusable/quantity
statuses; a resolved unusable leg precedes the filled/partial/empty classification.

Opening fills and probe decisions carry `ages` only with probes enabled. Each
book records its last committed update and each declared retained ladder's last
best price-or-quantity change, including exit ladders. Same-time updates commit
only their final state. Bounds charge the book timestamp plus one timestamp per
retained ladder, and the detached baseline needed for same-time comparison.

Pending decisions and arrivals catch up before later books refresh and at
terminal flush. They add no stream retention boundary or shift offset. A probe
retains its entity and arrival exit evidence across episode closure; its state
is reserved before insertion, with a 100,000-pending-scenario cap and the shared
512 MiB state budget. Episode metadata and each `(episode, sizing, confirmation)`
decision have shared owners. Scenario headers are charged on admission; actual
decision and arrival evidence growth is charged before retention, rather than
reserving every scenario's maximum configured depth upfront. Opening depth does
not bound future arrivals. Arrival walks stay native until row emission; saved
exit prefixes need cover at most that leg's actual fill, still within
`max_levels`. Scenario payloads release on resolution, shared evidence after its
last sibling; stale censor-event shells remain charged until their final pop.
See [the retention contract §6](specs/LEGACY_PROBE_RETENTION_V1.md#6-phase-aware-probe-retention-owner-authorized-follow-up).
Consuming more than `max_levels` fails for required entry walks, while exit
shortfalls keep their existing conservative valuation. Output keeps the existing
per-file, row and line caps, schemas and bytes.

`probe_reader` independently validates coverage, closed rows, opening equality,
walk limits/order/arithmetic, matched valuation, unwind losses, delay provenance,
computed times, statuses and resolution order. Arrival ladders, confirmation
ladders and quote ages remain writer-attested. Without probes there is no new
file or fill field; existing semantic outputs and the complement V1 golden stay
byte-identical. Synthetic full-cut and sparse-cut V4 tapes compare probe bytes;
the current decoder continues to reject obsolete wire v2. Five-bundle corpus
acceptance remains pending until the retained sample and independent screen are
available.

## 16. Strategy execution-realism rollout

The four opted-in policy versions (cross-venue arbitrage 4, same-venue
multi-market 2 and both implication covers 4) require recording t10 alongside
governing edge, delayed-fill probes and the closed flags policy. Fill episodes
add pairing/review/stale flags; non-null probe decisions additionally carry their
own value and native `{atoms,cost,taken,consumed}` walks. This enables exact causal
edge-per-set thresholds at later confirmations. The independent reader reprices
those decisions and recomputes flags; the new policy version selects the closed
schema. Earlier policies, including explicit old-policy probes, retain their
bytes. Details and bounds are in the
[producer contract](specs/STRATEGY_EXECUTION_REALISM_CONTRACT.md).
