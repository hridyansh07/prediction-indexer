# Research aggregates: corpus facts and cross-event views (V1)

Status: **proposed**. Extends [`RESEARCH_CORPUS_INPUTS_V1.md`](RESEARCH_CORPUS_INPUTS_V1.md)
and sits beside [`RESEARCH_EVENT_SHOWCASE_V1.md`](RESEARCH_EVENT_SHOWCASE_V1.md).
Supersedes Part A of the draft `RESEARCH_CORPUS_SCALE_V1.md` (§11).

## 0. Goal, placement and decisions

**Goal.** The event showcase answers "what happened in this event". This
pipeline answers "where does edge live across the corpus": by game, market
type, venue pair, sibling relationship, day and week. It ingests every
committed corpus result once into a small set of exact **fact tables**, then
computes **views** from them. A new view is a new query over the facts, never
another pass over the bundles.

**Placement: a separate stage after replay, not a step inside it.** One rule
decides where work goes:

| Work | Where | Why |
|---|---|---|
| Needs order-book state over time, one bundle at a time | a replay strategy (lens), run by the corpus runner, committed with a receipt | it reads canonical evidence |
| Crosses bundles, or only reshapes committed outputs | this pipeline | it reads only committed, verified results |

- The pipeline never reads canonical windows, never runs a strategy and never
  writes into a results tree. Changing a view never requires rerunning replay.
- It uses the research input contract unchanged: `inputs.discover`, the
  `--prefer-later` rule, the rule that a successful commit beats a failed one,
  and the strict `Files` reader.
- It reads committed results, not the showcase's event packs. Packs are a
  browser format and may change for display reasons. Both the pack build and
  this pipeline call the same adapters (`overlays`, `realism.probe_detail`,
  `game`, `metadata`), so no economic logic exists twice.

**Decisions.**

1. **Disagreement, not "mispricing".** The pipeline never claims to know a
   correct price. Two markets **disagree** when their quotes cannot both hold:
   buying the complete set or cover on the quoted asks costs less than its
   payout. That is exactly what the lenses already commit as **gross**
   episodes, before fees. An **edge** is a **net** episode: the disagreement
   still pays after fees at the walked size. Every view uses these two words
   and labels which one it shows.
2. **No new replay strategy in V1.** The lenses already cover each kind of
   relationship with a model-free constraint:

   | Relationship (context) | Lens |
   |---|---|
   | `IDENTITY` across venues (twins) | `cross` |
   | `MUTUAL_EXCLUSION` (complements, exhaustive sets) | `complement`, `multi`, `cross` |
   | `IMPLICATION`, `REVERSE_IMPLICATION` | `cover_same`, `cover_cross` |

   `OVERLAP` pairs have no constraint, so no model-free disagreement exists for
   them. They are out of scope, not inferred. Measuring how far apart quotes
   sit while they still overlap needs book state, so it would be a future
   replay lens (§12), not part of this pipeline.
3. **One opportunity is counted once** (§4). Overlapping episodes that compete
   for the same book depth are reduced greedily, keeping the one with the
   better execution, then the greater depth.
4. **Exact arithmetic in one place.** Money, edges, ratios and medians are
   exact rationals (`fractions.Fraction`), serialized like the research build
   (canonical decimal, or reduced `n/d` when nonterminating). Floats exist only
   as display columns beside their exact value. This pipeline becomes the owner
   of per-probe fill ratio and net after loss; the site's BigInt copy
   (`research-probes.ts`) is deleted when the site reads these fields.
5. **Normalize by exposure.** A total compared across categories is reported
   with its denominator: market-hours, pair-hours or events. A category with
   more capture never looks better merely for being larger.
6. **Selection bias is part of the result.** The corpus contains only events the
   targeter selected: at least two venues and the $25,000 moneyline volume gate.
   Every view document carries this population statement (§6.5).
7. **Relationship findings stay conditional.** Episodes flagged
   `settlement_review` keep the flag in every fact and view row, and views
   report them as separate columns, never silently mixed in.

**Non-goals:** a tournament or league dimension (no structured field exists in
contexts; §12); match-phase from game state (most events have none); remote
hosting; any change to committed results, the SDK readers or the showcase
build.

## 1. Inputs

- **Results:** the same key directories and `--results-root` as the showcase
  build, discovered by `inputs.discover` with the same commit choice. Superseded
  results are recorded with their state. For run2 that is the 8 keys in
  `--prefer-later` order.
- **Per event, from the committed result:**
  - `context/context.json`: game, sport, topology, participants, scheduled start
    (`activation_at`), markets with `market_type`, and `relationships`;
  - the profile lens: `groups/profile/summary.json` (`books[]`: `usable_ns`,
    `two_sided_ns`, `unusable_ns`, `not_initialized_ns` per instrument,
    orientation and scope) and `availability.ndjson` (usable intervals per
    book), read as `build.availability_document` reads it;
  - each economic lens: its episodes through the `overlays` adapter, and its
    probes through `realism.attach_probes` / `probe_detail`, with the existing
    per-event bounds (1,000,000 probe rows, 128 MiB of source, 1 MiB per line,
    6 GiB retained charge).
- **Configuration:** `configs/research_aggregates.json` (§7).
- An event whose context is missing (`context: missing`) contributes its
  episodes, but its game, market types and relationships are `null` and
  `context_state` says why. It is never dropped.

## 2. Pipeline and commands

```
python -m replay.research aggregate --prefer-later --results-root R KEY_DIR... \
    --out OUT [--config configs/research_aggregates.json]
python -m replay.research aggregate-check OUT/<version>
```

Two stages, one command:

1. **Extract**, per event, into a **fragment**: that event's rows of every fact
   table (§3), plus the selection (§4).
   - A fragment lives at
     `OUT/fragments/<bundle_id>/<fragment_sha>/`, where `fragment_sha` hashes
     the fragment's **content** input identities: the context SHA-256, each
     configured lens's state and output identity (the SHA-256 of its
     `manifest.json` and `content_receipt.json`), the profile's, the extractor
     version and the aggregates configuration SHA-256.
   - The corpus key and the corpus receipt are deliberately left out. The key
     is provenance only (it is a column of `events`), so results recommitted
     under a different key with identical outputs reuse their fragments. This
     is the room left for the corpus-key change that drops the image and the
     source commit from the key: nothing here depends on how a key is derived.
   - An existing fragment with the same `fragment_sha` is reused after its
     manifest's identities verify. So a rerun after adding one bundle, or
     recommitting one, extracts only that bundle.
   - Each event is extracted, written and released before the next, exactly as
     the showcase build does. Memory follows the largest event.
   - An event that fails a bound records a visible `extract_failed` row in
     `events` with its message. The run continues and exits 1.
2. **Views**, from all chosen fragments (§6). This stage reads only the columns
   each view needs.

**Output** is one content-addressed version, written like the research build:

```
OUT/
  current.json                     replaced last
  fragments/<bundle_id>/<sha>/...  reusable across versions
  <version>/
    manifest.json                  inputs, superseded, config, every fragment and file identity
    facts/<table>.parquet          the fact tables, concatenated in bundle-id order
    views/<view>.json              each view document
    check.json                     the independent checker's result (§9)
```

- `version` hashes the manifest content. An identical rerun reuses the version;
  a different one under the same version fails rather than rewrite it.
- Exact values are Parquet strings with a `_exact` suffix; float display
  columns carry no suffix. Parquet writer options are fixed so output is
  byte-deterministic.
- Put `OUT` on a POSIX filesystem (the Mac's disk is fine; the facts are a few
  GB at most).

**`aggregate-check`** recomputes every view from `facts/` with a separate,
deliberately naive implementation and writes `check.json` (§9.3).

## 3. Fact tables

The schemas are code: `replay/research/aggregate/facts.py` (`SCHEMAS`). That
module is the contract between extraction, views and the checker; this section
says where each column comes from. Grains are fixed. `bundle_id` is on every
row. Times are integer nanoseconds. A column ending `_exact` is an exact
rational string (`realism.exact_ratio`: canonical decimal, or reduced `n/d`);
the float of the same stem is display only.

**Two facts from run2 shaped these tables.**

- A market pair usually carries several relationships at once, because
  relationships are between **claims**, not markets. In 30 events, 708 of 2,957
  related market pairs mixed types (for example `IDENTITY+MUTUAL_EXCLUSION`: a
  Kalshi BBL market twins Polymarket's BBL outcome and excludes its HERO
  outcome). So relations are claim pairs, and an episode's relation is the
  relationship between its legs' claims (`descriptor.mask_legs[].claim_id`).
- Gross episodes carry no fill: no quantity, no net, no probes. Their size is
  `maxima.gap_gross`: the largest per-set gross gap during the episode.

### 3.1 `events`: one row per discovered event

`bundle_id`, `event_id`, `corpus_key`, `key_prefix`, `state` (the research
event state, `no_profile`, or `extract_failed`), `message`, `context_state`,
`game`, `sport`, `topology`, `title`, `participants`, `scheduled_start_ns`,
`capture_start_ns`, `capture_end_ns`, `period_basis`, `event_date`,
`event_week`, `venues`, `book_count`.

- `scheduled_start_ns`: the first transition scope's `scheduled_start_ns`;
  otherwise the context evidence's `activation_at`; otherwise `null`.
- `period_basis` is `scheduled_start`, or `capture_start` when there is no
  scheduled start. `event_date` is the UTC date (`YYYY-MM-DD`) of that instant;
  `event_week` its ISO week (`YYYY-Www`).
- `sport` and `topology` come from the context evidence when present, else
  `null`.

### 3.2 `event_lenses`: one row per (event, configured lens)

`bundle_id`, `lens`, `state` (`ok`, `failed`, `excluded`, `not_run`,
`reference_unavailable`), `reason`, `gross_episodes`, `net_episodes`,
`probes_state`. A failed or missing lens is a row, never an absence.
`reference_unavailable` means the lens's committed probe policy does not
contain the configured reference cell (§7); its episodes are still extracted,
with `ref_status` `null`.

### 3.3 `books`: one row per (event, written book, profile scope)

`bundle_id`, `book` (the index in `metadata.book_rows`), `instrument`,
`market_id`, `venue`, `orientation`, `market_type`, `scope`, `claim_id`,
`profile_state`, `usable_ns`, `two_sided_ns`, `unusable_ns`,
`not_initialized_ns`. The durations come from the profile summary's `books[]`
row with the same instrument, orientation and scope. A written book with no
profile row has one row with `scope` `null`, `profile_state` `missing` and
`null` durations, and is counted in the coverage view.

### 3.3b `markets`: one row per (event, market)

`bundle_id`, `market_id`, `venue`, `market_type`, `two_sided_ns`, `usable_ns`,
`availability_state`.

- `two_sided_ns` = Σ over profile scopes of the **largest** `two_sided_ns` among
  the market's books in that scope. A Kalshi market has an outcome and a
  complement book, and a Polymarket market one book per token; summing them
  would count one market's quoting two or three times. The maximum is a lower
  bound of the union, which is good enough for a denominator.
- `usable_ns` is the measure of the union of the market's books' `usable`
  availability intervals (§5), or `null` when `availability_state` is
  `missing`.
- **Market-hours** everywhere in the views are Σ `markets.two_sided_ns` /
  3.6×10¹².

### 3.4 `relations`: one row per related claim pair in an event

`bundle_id`, `left`, `right` (claim references `market_id#claim_key`, sorted,
left < right), `left_market_id`, `right_market_id`, `relationship`, `coverage`,
`scope`, `same_venue`, `state`.

- Read from the context evidence's `detail.context.relationships`. Every
  evidence record repeats them; rows are deduplicated on (`left`, `right`,
  `relationship`, `coverage`, `scope`).
- If one claim pair carries two different relationships, both rows are kept
  with `state: conflict` and episodes on that claim pair get `relation: null`.
  Otherwise `state` is `ok`.

### 3.5 `episodes`: one row per committed lens episode

Identity and timing:
`bundle_id`, `lens`, `episode_id`, `kind` (`gross`, `net`), `basket_kind`,
`route_id`, `scope`, `start_ns`, `end_ns`, `duration_ns`, `censored`,
`end_reason`.

What it trades:
- `legs_key`: the sorted distinct `instrument|orientation` strings joined with
  `,`. Two episodes compete for depth when their leg sets intersect (§4);
- `market_set`: the sorted distinct leg `market_id`s joined with `,`, the key
  views group by; `market_count`;
- `venues` (sorted distinct), `venue_pair` (them joined with `+`);
- `market_types`: the sorted **distinct** market types of the legs' markets
  joined with `+` (`map_winner+series_moneyline`; two `map_winner` markets give
  `map_winner`); a leg whose market type is unknown contributes `unknown`;
- `relation`: for an episode with exactly two legs on two distinct claims, the
  `relationship` of that claim pair in `relations` (`null` if absent or in
  conflict); otherwise `null`. `negated_legs`: how many legs buy a negated claim
  (`mask_legs[].negated`). An `IDENTITY` relation with one negated leg is a
  twin bought on opposite sides;
- `pairing_class`, `settlement_review`, `stale_legs` (count), `flags_state`.

Size, exact:
- `gap_gross_max_exact`, `gap_net_max_exact`: the episode row's `maxima`
  divided by 10^`value_scale`, per set, in the lens unit; `null` if absent.
  Present on gross and net episodes.
- Net episodes with a fill: `net_exact`, `net`, `net_unit`, `quantity_exact`
  (contracts), `edge_per_set_exact`, `t10_value_exact`, exactly the overlay
  adapter's metrics. Gross episodes have them `null`.

Timing against the event:
`event_date`, `event_week` (from the event, so an event's episodes and its
market-hours always fall in the same bucket),
`seconds_from_scheduled_start_exact` (`(start_ns − scheduled_start_ns)/10⁹`,
`null` without a scheduled start).

Execution at the reference probe (§7), joined from `probes`:
`ref_status`, `ref_matched_sets_exact`, `ref_decision_sets_exact`,
`ref_fill_ratio_exact`, `ref_net_after_loss_exact`, and `ref_executed_exact`:

| `ref_status` | `ref_executed_exact` |
|---|---|
| `filled`, `partial`, `empty` | `ref_net_after_loss_exact` |
| `not_confirmed`, `decision_untradeable` | `0` (nothing traded) |
| `unusable`, `censored`, or no reference row | `null` (unknown) |

`empty` means no complete set matched ([`EXECUTION_DELAY_V1.md`](EXECUTION_DELAY_V1.md)
§2.5), not that nothing traded. A probe can fill one leg, match nothing, and unwind
that leg at a loss, so an empty probe's value is its net after leg loss (`0` when
nothing filled). Extractor version 2 counted it as `0`, which hid one-sided losses;
extractor version 3 (`EXTRACT_VERSION = 3`) charges them. Because selection ranks by
`ref_executed_exact` (§4), the change can also change which episode is selected.
`unusable` stays unknown: the unusable leg's outcome is not modelled.

Selection (§4): `selected`, `selection_rank`, `displaced_by`.

### 3.6 `episode_legs`: one row per (episode, leg)

`bundle_id`, `lens`, `episode_id`, `leg`, `instrument`, `market_id`, `venue`,
`orientation`, `market_type`, `book` (`overlays.book_mapper`, `null` if
unmapped), `claim_id`, `negated` (from `mask_legs`, `null` if absent).

### 3.7 `probes`: one row per probe, scalar fields only

`bundle_id`, `lens`, `episode_id`, `sizing`, `confirm_ms`, `arrival_ms`,
`sequencing`, `status`, `matched_sets_exact`, `decision_sets_exact`,
`fill_ratio_exact`, `value_exact`, `leg_loss_gross_exact`,
`net_after_loss_exact`, `value_unit`, `decision_edge_per_set_exact`,
`decision_edge_state`. The exact inputs are `realism.probe_detail`'s fields.

- `fill_ratio = matched_sets / decision_sets`, `null` when either is `null` or
  `decision_sets` is 0.
- `net_after_loss = value − leg_loss_gross`, `null` when `value` is `null`;
  a `null` loss with a non-null value is `value`.
- Both must equal what `research-probes.ts` displays today for the same row
  (§9.1). The sign convention is the one fixed after F1: a sold-leg shortfall is
  a loss.
- The nested decision walks, quote ages and arrival legs are not copied.

### 3.8 `market_sets`: one row per (event, market set with at least one episode)

`bundle_id`, `market_set`, `market_count`, `market_types`, `venues`,
`venue_pair`, `relations` (sorted distinct non-null `relation` values of its
episodes), `joint_usable_ns`, `joint_state`.

- `joint_usable_ns`: the measure of the times when **every** market in the set
  is usable (§5), computed during extraction from the availability intervals.
  `joint_state` is `ok`, or `missing` (no availability file; `joint_usable_ns`
  `null`).

## 4. Counting an opportunity once

Within one event and one `kind`, across all lenses:

- **Conflict.** Two episodes conflict when their half-open intervals
  `[start_ns, end_ns)` overlap and their leg sets (`legs_key` split on `,`)
  intersect: they would consume the same side of the same book at the same
  time. This is today's `overlap_links` relation, widened from one lens to all
  lenses.
- **Priority**, highest first:
  1. `ref_executed_exact`, descending; `null` ranks below every known value;
  2. `quantity_exact`, descending (depth); `null` below every known value;
  3. `net_exact`, descending; `null` last;
  4. `duration_ns`, descending;
  5. lens order in the configuration, then `episode_id`, ascending.

  Gross episodes have no execution, depth or net, so they are ranked by
  duration.
- **Greedy selection.** Visit episodes in priority order. Select an episode if
  it conflicts with no episode already selected; otherwise record
  `displaced_by` as the earliest-visited selected episode it conflicts with.
  `selection_rank` is the 1-based visit position within (event, kind).

Greedy beats keeping one episode per overlap group: groups chain (A overlaps B,
B overlaps C), while A and C can both be real, separate opportunities.

Rules for using the selection:

- **Counts and money** (episodes, Σ net, Σ executed, median edge) use
  `selected` episodes. Every view also reports the unselected count, so the
  reduction is visible.
- **Time** (disagreement time, edge time) uses the **union** of the intervals of
  all episodes of that kind on the market set, selected or not. Overlapping
  routes on the same set never add time twice.

## 5. Definitions

- **Usable interval** of a book: an `availability.ndjson` row of that book with
  `state: usable`, as `build.availability_document` reads it. A market is usable
  when at least one of its books is.
- **Joint usable time** of a market set: the measure of the intersection over
  its markets of each market's usable union. The denominator for that set's
  disagreement share.
- **Disagreement time** of a market set: the measure of the union of its
  `gross` episode intervals. **Edge time**: the same over `net` episodes.
- **Disagreement share** = disagreement time ÷ joint usable time (exact; `null`
  when the joint time is 0 or `null`).
- **Median:** of an even count, the mean of the two middle values (exact).
  **Percentile p:** nearest rank, the value at 1-based position ⌈p·n⌉ of the
  ascending values. All are computed on exact values; `null` for no values.
- **Censored:** an episode open at capture end. Duration statistics report the
  censored share beside them; censored durations are lower bounds.
- **Periods:** `event_date` and `event_week` in UTC (§3.1).
- **Numbers in views:** each statistic `x` is written twice, `x_exact`
  (string or `null`) and `x` (float or `null`, display only). Seconds are
  ns/10⁹, hours ns/3.6×10¹², both exact.

### 5.1 Decided times and episode phase (aggregate/facts/extractor version 2)

These are retrospective quote-based tags, not official settlement or game-state
facts. They do not change selection, `settlement_review`, or any existing view's
numbers. Extraction streams committed profile `transitions.ndjson(.zst)` through
`Files(...).lines("transitions.ndjson")`, using `profile_tables` for each book's
`price_scale` and `market_id`. Retained transition state is bounded per book.

- Consider only `type: top`, `validity: usable` rows with at least one side.
  Midpoint is the exact Fraction mean of present bid/ask prices, each scaled by
  10^price_scale. A midpoint ≥ `decided.high` or ≤ `decided.low` is extreme,
  including equality and one-sided quotes.
- A book's decided time starts its **final run** of extreme considered rows.
  A non-extreme considered row resets it. Unusable rows, non-top rows and rows
  with neither side are ignored, including between scopes. A final
  non-extreme considered row leaves the book undecided.
- `markets.decided_ns` (nullable int64) is the minimum decided time of the
  market's books. `markets.decided_state` is `decided`, `undecided` (considered
  rows but no decided book), `no_quotes` (no considered rows), or
  `profile_unavailable`.
- `events.series_decided_ns` (nullable int64) is the minimum over markets
  whose `market_type` is `series_moneyline`, across all venues.
  `events.series_decided_state` is `decided`, `undecided` (series markets
  exist but none decided, including no quotes), `no_series_market`, or
  `profile_unavailable`. Events whose extraction fails retain no profile facts
  and carry `profile_unavailable`.
- `episodes.leg_decided_ns` is the minimum decided time over the distinct
  market IDs in that episode's `episode_legs`, or null.
  `seconds_to_series_decided_exact` is `(series_decided_ns − start_ns)/10⁹`
  rendered as an exact string, or null without a series decided time.

`episodes.phase`, using episode `start_ns`, has this precedence:

1. `post_match`: series decided time is known and start ≥ series decided time.
2. `after_leg_decided`: leg decided time is known and start ≥ leg decided time.
3. `leg_deciding`: leg decided time is known and leg decided time − start ≤
   `decided.deciding_window_ms` × 10⁶.
4. `pre_match`: scheduled start is known and episode start is earlier.
5. `in_play`: otherwise (also when scheduled start is unknown).
6. `undetermined`: overrides the above only when the event profile is unavailable.

The independent aggregate checker recomputes phase, leg decided time and exact
series offset from the facts and configuration. The independent
`scripts/research_decided_spotcheck.py VERSION_DIR KEY_DIR... --sample N --seed S
[--bundle ID]` rederives book, market and series decided times from committed
profiles without importing `replay.research.aggregate`; its JSON report lists
every mismatch. Repeat `--bundle` to include specific bundles alongside a
deterministic sample of ok events.

## 6. Views

Each view is one canonical JSON document (`jsonio.dumps`) at
`views/<view>.json`:
`{view, view_version: 2, config_sha256, population, notes, rows}`. Rows are
sorted explicitly as stated. The site and any later tool read these documents;
they never recompute them. Only events with `state` `ok` contribute
episodes, markets and books.

### 6.1 `sibling_disagreement` and `sibling_pairs`: which related markets disagree most

Answers: per game and market type, which sibling or twin market sets disagree
most, and for how long.

**`views/sibling_pairs.json`**: one row per `market_sets` row:
`bundle_id`, `title`, `event_date`, `game`, `market_set`, `market_types`,
`relations`, `venue_pair`, `market_count`, `lenses` (sorted, that produced
episodes on the set), `joint_usable_s`, `disagreement_s`, `disagreement_share`,
`longest_gross_s`, `gross_episodes` (all), `gross_selected`,
`gap_gross_max` (the largest `gap_gross_max` of its gross episodes),
`gap_gross_median` (median of its gross episodes' `gap_gross_max`), `edge_s`,
`net_episodes` (all), `net_selected`, `net_sum` (selected), `edge_per_set_median`
(selected net), `executed_sum` (selected, known only), `executed_unknown`
(selected net episodes with `ref_executed` null), `settlement_review_net`
(selected net episodes flagged). Sorted by `disagreement_share` descending
(`null` last), then `bundle_id`, `market_set`.

**`views/sibling_disagreement.json`**: class rows, grouped by
(`game`, `market_types`, `venue_pair`):
`pairs`, `events`, `joint_usable_h`, `disagreement_h`, `disagreement_share`
(pooled: Σ disagreement ÷ Σ joint, over pairs with a known joint time),
`pair_share_median`, `pair_share_p90`, `gross_duration_median_s` (selected
gross), `gap_gross_median` (over all gross episodes' `gap_gross_max`),
`edge_h`, `net_selected`, `net_sum`, `edge_per_set_median`, `executed_sum`,
`executed_unknown`, `settlement_review_net`, `relations` (sorted distinct), and
`top_pairs`: the configured number of pair rows with the highest
`disagreement_share`, in the pair-row order, each carrying
`bundle_id`, `title`, `event_date`, `market_set`, `disagreement_share`,
`disagreement_s`, `net_sum`. Classes sort by `game` (`null` last), then pooled
`disagreement_share` descending (`null` last), then `market_types`,
`venue_pair`.

### 6.2 `edge_by_period`: median edge per day and per week, by market type

Rows, one per (`period_kind` ∈ {`day`, `week`}, `period`, `market_types`), over
selected **net** episodes:
`events` (events of the period with at least one market of every type in
`market_types`), `market_hours` (Σ `markets.two_sided_ns` of those events'
markets whose type appears in `market_types`), `net_selected`,
`edge_per_set_median`, `edge_per_set_p90`, `net_sum`, `net_per_market_hour`,
`executed_sum`, `executed_per_market_hour`, `executed_unknown`,
`settlement_review_net`, `gross_selected`, `disagreement_h` (Σ over the
period's market sets of that `market_types` of the gross union time).

- The row set: every `market_types` value of any episode in the corpus, crossed
  with every period in which at least one event qualifies for it. Periods with
  markets but no episodes appear with zero counts, so an empty day is visibly
  empty, not missing.
- For a mixed set such as `map_winner+series_moneyline`, `market_hours` sums
  both types' markets. This is stated in `notes`.
- Sorted by `period_kind` (`day` first), `period`, `market_types`.

### 6.3 `disagreement_duration_by_venue_pair`: how long disagreements last

Rows, one per (`venue_pair`, `lens`, `kind`), over selected episodes:
`episodes`, `duration_median_s`, `duration_p75_s`, `duration_p90_s`,
`duration_p99_s` (the configured percentiles), `duration_max_s`, `share_ge`
(a list, one `{threshold_ms, share_exact, share}` per configured threshold:
the share of episodes with `duration_ns ≥ threshold`), `censored_share`, and
`pair_hours` (Σ `joint_usable_ns` of the distinct (event, market set) the
episodes are on, each counted once; `null` joint times are skipped and counted
in `pair_hours_unknown`).

Plus one `lens: "all"` row per (`venue_pair`, `kind`) pooling the lenses.
Sorted by `venue_pair`, `kind`, then `lens` with `all` first.

### 6.4 `coverage`: what the views stand on

One document with `rows: []` and a `coverage` object: events by `state`, by
`context_state` and by `period_basis`; lens rows by (`lens`, `state`); books by
`profile_state`; markets by `availability_state`; market sets by `joint_state`;
episodes by (`kind`, `ref_status`) including `null`; selected and unselected
episodes by `kind`; relations by `state`; and superseded inputs by state (from
the manifest). Every exclusion elsewhere is counted here.

### 6.5 Population statement

Each document's `population` holds: the corpus version (the aggregate version),
the inputs (key prefixes and bundle counts), the event count by state, the
`event_date` range, and the fixed text "Events selected by Targeter v2: at least
two venues and at least USD 25,000 known combined moneyline volume. Statistics
describe this population, not all markets."

### 6.6 Conventions fixed by the implementation

The views stage and the independent checker were written separately from this
spec and reconciled on run2 data. Where the text above was silent, both follow:

- **Unselected counts:** pair, class and period rows carry `gross_unselected`
  and `net_unselected` (class and period rows also `gross_selected`), so the
  reduction of §4 is visible in every view.
- **Coverage groups** are lists of `{<key>: value, count}` rows, nulls last,
  null kept as JSON `null`. `episodes_by_kind_selection` holds
  `{kind, selected, unselected}`. A superseded input without a state counts as
  `superseded`.
- **Population** holds `inputs`, `events_by_state`, `event_date_range` (ok
  events) and the fixed statement. It does not name the aggregate version: the
  version hashes the documents, so it cannot be inside them.
- **`top_pairs`** ranks only pairs with a known `disagreement_share`.
- **Settlement review (decision 7):** a selected net episode flagged
  `settlement_review` is excluded from `net_selected`, `net_sum`, the edge
  medians and percentiles, `executed_sum` and `executed_unknown`. It is counted
  in `settlement_review_net` and summed in `settlement_review_net_sum`. On run2
  this matters: about $1.0M of the $1.2M selected net is flagged (all of
  `cover_same`, about half of `cross`), most of it from one event.
- **Class sums:** `disagreement_h` and `edge_h` sum every pair of the class;
  `joint_usable_h` and the pooled share use pairs with a known joint time.
- **Gross size:** `gap_gross_max` and `gap_gross_median` use every gross
  episode with a recorded gap, selected or not (size is a property of the
  disagreement, not of the depth it would consume).
- **Durations:** `longest_gross_s` uses every gross episode; duration
  statistics, `share_ge`, `censored_share` and `pair_hours` use selected
  episodes; a (`venue_pair`, `lens`, `kind`) row exists only with a selected
  episode.
- **Periods:** a cell is any (`period`, `market_types`) with a qualifying event
  or an episode; a null market type is `unknown`; a null `two_sided_ns` adds 0
  to market-hours; per-market-hour values are `null` at 0 market-hours.
- **Percentile names** come from the configuration: `0.75` is `p75`.
- **`displaced_by`** is the displacing episode's `episode_id` (lens order breaks
  ties, so the id is unambiguous within the event and kind).
- **Config hashes** are SHA-256 of the canonical `jsonio.dumps` of the loaded
  configuration.

### 6.7 `edge_by_phase`: separate in-play spreads from post-match artifacts

One row per `(lens, pairing_class, phase)` over selected **net** episodes,
including settlement-review episodes. Sort ascending by those three keys,
nulls last. There is no pooled `all` lens row.

- `episodes`: all selected net episodes in the cell.
- `net_sum`: unflagged net only; `settlement_review_episodes` and
  `settlement_review_net_sum`: flagged count and net, reported separately.
- `ref_executed_sum`: known reference execution over unflagged episodes,
  following §3.5 (no-trade zero, unknown skipped; empty sum zero).
- `median_edge_per_set` and `median_duration_ms`: medians over all selected net
  episodes in the cell, including review; null edges skipped. Durations are
  ns/10⁶, exact; censored durations remain lower bounds.

Every statistic uses the `_exact` string plus display-float convention. The
coverage view also carries `events_by_series_decided_state`, counting all
events. The site exposes this view as its fifth section, **Edge by phase**
(`ag_view=phase`), with the existing strategy/lens filter, column guide and
definitions of all six phases. The checker independently recomputes this view.

### 6.8 Exchange settlements and voided-event exclusion (view version 3)

`aggregate ... --settlements DIR` optionally adds exchange payouts after
`write_facts`, streaming the written facts one event at a time. Extraction,
`EXTRACT_VERSION`, `FACTS_VERSION` and fragment identities stay unchanged.
Without this flag the version-2 output, including its version ID, is byte-identical.
With it, documents use `view_version: 3` and three additive fact tables live in
`facts/`; their schemas are owned by `aggregate/settlements.py`.

#### Verified pull input

The directory contains `manifest.ndjson`, every response it lists, and exactly
one required `limitless-slugs.json` sidecar. Each manifest line records
`{path, url, status, fetched_at_ns, sha256, bytes}`. Verify every file's hash and
length before interpreting responses. Reject missing files, duplicate paths,
unsafe paths and unlisted files; ignore `._*` and `.DS_Store`. Only status-200
bodies are parsed. A market absent from every parsed response is `missing`.
The sidecar is a JSON object mapping numeric Limitless market-ID strings to
sorted lists of subscription-ID slug strings; missing or malformed sidecars
fail the run. Settlement input is never modified.

The manifest's `inputs` becomes `{corpus: <original inputs>, settlements:
{manifest_sha256, sidecar_sha256, file_count}}`, with the response count as
`file_count`. Both hashes bind the exact source bytes.

#### Market normalization and leg payouts

All payouts use exact Fractions; ISO UTC timestamps retain microseconds as
integer nanoseconds.

- **Kalshi**, keyed `kalshi:<ticker>`: `yes_value` is
  `Fraction(settlement_value_dollars)`. State is `normal` for finalized/settled
  markets with result yes/no and value 0 or 1; `void` for scalar results or
  finalized/settled nonbinary values; otherwise `unsettled`. `close_time` is
  `close_ns`; `settlement_ts` is `settled_ns`. A non-negated leg pays yes_value;
  a negated leg pays 1 − yes_value, only when settled.
- **Polymarket Gamma**, keyed `polymarket:<id>`: only closed markets with
  `umaResolutionStatus: resolved` pay the exact `outcomePrices[i]` for
  `clobTokenIds[i]` (both JSON-encoded lists). All binary prices mean `normal`;
  any fractional price means `void`; unresolved markets are `unsettled`.
  `closedTime` is `resolved_ns` only, never the match end. A leg identified by
  `polymarket:<token>` pays that token's price.
- **Limitless**, keyed `limitless:<id>`: RESOLVED with winningOutcomeIndex 0
  or 1 is `normal`, otherwise `unsettled`. Record state only; the corpus has
  no Limitless episode legs. Unknown leg payouts are null.

#### Additive facts and exclusion

- **`settlements`**, one row per written `(bundle, market)`:
  `bundle_id`, `market_id`, `venue`, `market_type`, `state` (normal, void,
  unsettled, missing), nullable `close_ns`, `settled_ns`, `resolved_ns`,
  `yes_value_exact`, `prices` (exact strings in token order), `source_path`.
- **`event_settlements`**, one row per event: `bundle_id`,
  `official_end_ns`, `series_settlement`, `excluded`, `exclusion_reason`.
  Official end is the minimum close_ns of the event's normal/void Kalshi
  series_moneyline markets, else null. Series state is `no_series_market`
  when none exist; `venues_disagree` when settled series markets include both
  normal and void; `void` when every settled series market is void; `normal`
  when all series markets are normal; otherwise `unsettled`.
- **`episode_settlements`**, one row per episode, all lenses and kinds:
  `bundle_id`, `lens`, `episode_id`, `settlement_state`, `payout_exact`,
  `actual_net_exact`, `after_official_end`. State is void if any leg market
  is void, otherwise unsettled if any payout is unknown, otherwise normal.
  Payout is the sum of every leg's payout, null unless all are known.
  Actual net is `net + (payout − 1) × quantity`, null unless all three inputs
  are known. Covers can pay more than $1. After-official-end is start_ns ≥
  official_end_ns, or null without an official end.

Exclude a whole bundle when any series_moneyline market is void **or any
episode_legs row is on a void market**, including unselected gross legs from
any lens. Reason precedence is `series_voided` for series state void,
`venues_disagree` for that series state, then `edge_on_voided_market`.
No event IDs or venue-specific exceptions participate in this rule.

Every existing view removes excluded bundles, including events, markets,
episodes, denominators and coverage/population counts. Facts remain intact.
Coverage adds `excluded_events: {counts_by_reason, events}` with a sorted
`{bundle_id, title, reason}` list, and `settlement_states` (kept markets by
venue × state).

#### Settlement views and site

`edge_by_settlement` groups kept selected net episodes, **including review**,
by `(lens, pairing_class, phase, late)`, ascending with nulls last. Late is:

- `before_decided`: phase is neither post_match nor after_leg_decided;
- `late_open`: one of those phases, but after_official_end is not true;
- `after_official_end`: one of those phases and after_official_end is true.

Columns are `episodes`, `settlement_review_episodes`, all-episode `net_sum`,
`actual_net_sum` over settled-normal episodes only, `unsettled_episodes`,
all-episode `ref_executed_sum` (no-trade zero, unknown skipped),
`median_edge_per_set` and `median_duration_ms`. Counts are integers; monetary
statistics and medians use exact/display pairs. There is no pooled all-lens
row. Document `totals` pools episode counts and the three monetary sums for
the headline; the browser never derives money.

`edge_by_phase` also adds normal-settlement `actual_net_sum` (unflagged) and
`settlement_review_actual_net_sum` (flagged), preserving its separate columns.
The site shows paper and **actual net (real payouts)** together, links the
excluded-event count to the reason list, and exposes the sixth section as
`ag_view=settlement`, with the lens filter, column guides and late definitions.
These are modeled opportunities, not realized execution profits.

`aggregate-check VERSION --settlements DIR` independently verifies the raw
input, normalizes payouts, reconstructs all three tables and exclusions, and
recomputes every filtered view without importing settlements.py or views.py.
Offline tests cover contracts, tampering, required sidecars, negation, exclusion
precedence, covers paying above $1, legacy byte identity and checker agreement.

`scripts/research_settlements_pull.py FACTS_DIR RESULTS_ROOT OUT_DIR` is an
explicit, separate public read-only pull with 1.2-second pacing and retry/backoff
for 429/5xx. It refuses existing output directories, writes verbatim responses,
their manifest and the required sidecar, and obtains Limitless slugs from bundle
contexts' subscription_ids. Tests exercise only pure chunk/URL helpers; they
never run the pull or contact exchanges.

## 7. Configuration: `configs/research_aggregates.json`

```json
{
  "aggregates_version": 2,
  "decided": {"high": "0.97", "low": "0.03", "deciding_window_ms": 600000},
  "lenses": ["cross", "cover_cross", "cover_same", "multi", "complement"],
  "reference_probe": {"sizing": "edge", "confirm_ms": 500, "arrival_ms": 500,
                      "sequencing": "simultaneous"},
  "duration_thresholds_ms": [1000, 10000, 60000],
  "top_pairs_per_class": 20,
  "percentiles": ["0.75", "0.9", "0.99"]
}
```

- The run2 probe grid is sizings `edge`, `t10`; confirm 0, 500, 1000 ms; arrival
  100, 250, 500, 1000, 2000 ms; sequencing `simultaneous`, `slow_first`. The
  reference is its middle cell, with `edge` sizing because that is the size the
  episode itself walked (its `quantity`).
- Extraction rejects a reference setting outside a lens's committed probe
  policy, per lens, as a visible `lens` state; it never substitutes another
  cell.
- `decided` is closed: `high` and `low` are finite decimal strings in [0, 1],
  low < high; `deciding_window_ms` is a nonnegative integer. Changing it changes
  the configuration identity and re-extracts fragments. Facts and extractor
  versions are 2, so pre-phase fragments cannot be reused.

## 8. Bounds and resources

- Extraction holds one event, under the existing per-event probe bounds. The
  largest bundle (ecc7a37c, 275,160 probe rows) took 16 s and 728 MB in the
  showcase build; extraction does the same reads.
- The views stage holds the episode columns it needs: about 1 M episode rows
  for run2 (≈ 800 per event: 119,942 episodes in a 150-event sample). A bound of 10,000,000
  episodes fails the stage visibly.
- Expected run2 cost: extraction close to the showcase build's 42 min, views a
  few minutes. Fragments mean a later rerun extracts only changed bundles.

## 9. Tests and acceptance

1. **Python, offline**, on small hand-built results (the existing research
   fixtures, extended):
   - fact rows for an event with a missing context, a failed lens and a book
     with no profile row: all visible, none dropped;
   - `relations` deduplication and the conflict state;
   - `fill_ratio` and `net_after_loss` equal `delayed_summaries`' arithmetic on
     the same rows, including null value, null loss and a nonterminating ratio;
   - **selection:** a chain A–B–C where A and C are both selected; a tie broken
     by depth; a `null` execution ranking last; a conflict across two lenses; no
     conflict between `gross` and `net`;
   - union time: two overlapping gross episodes on one set count their union
     once;
   - joint usable time from hand-made availability intervals;
   - exact median for odd and even counts, and nearest-rank percentiles;
   - fragment reuse: an unchanged event is not re-extracted; a recommitted one
     is; a tampered fragment fails verification;
   - byte-identical output for an identical rerun.
2. **Each view** on a hand-computed fixture of three events, with the expected
   documents written out by hand.
3. **Independent checker** (`aggregate-check`). It reads `facts/*.parquet`
   with plain `pyarrow` and recomputes every view with straightforward loops and
   its own interval union, sharing no code with the views stage except the
   Parquet schemas. `check.json` lists every mismatch; acceptance requires none.
4. **Real data, run2:**
   - aggregate all 8 keys; record wall time, peak memory and output size;
   - every fact count agrees with the showcase build: events by state, lens
     states, and episode counts per event and lens against `events.json`;
   - for the 30-bundle sample, every probe's `fill_ratio` and
     `net_after_loss` equal the values the showcase site computes from the same
     pack;
   - `aggregate-check` passes;
   - bundle_991a64db is a visible `extract_failed` until
     `fix/implication-pair-bound` lands.

## 10. Branch and work plan

**Base.** Work happens on `feat/research-aggregates`, which preserved the old
aggregate code. Its first commit merges `feat/research-showcase` (once that
branch's pending e2e fixes are committed). The merge keeps the showcase's build
as it is; the old aggregate-only code (`summarize`, `viability`,
`delayed_summaries`, `pair_loss_comparisons`, `volatility_document`, the
Parquet schemas) moves into `replay/research/aggregate/` instead of back into
the build modules. Nothing is rewritten.

| Step | Scope | Gate | Size |
|---|---|---|---|
| 1 | Merge; fact extraction (§3), fragments, `aggregate` command | §9.1 fact, fragment and arithmetic tests; 30-bundle sample extracted | ~1 day |
| 2 | Selection (§4), views (§6), `aggregate-check` | §9.1 selection tests, §9.2, §9.3 on the sample | ~1 day |
| 3 | Site: an Aggregates tab on `/research` (§10.1) | `node --test` on fixture views; e2e loads each view | ~1 day |
| 4 | Full run2 aggregate and acceptance (§9.4) | all of §9.4 | ~½ day, mostly waiting |

Steps 1–2 are Python; step 3 is TypeScript on the showcase site. Each step is
handed to an implementation agent with its gate.

### 10.1 Site (step 3)

- `/research` opens on an **Aggregates** tab; the events list stays as the
  second tab. A local mount `/aggregates` serves `OUT` read-only, like
  `/corpus`.
- One panel per view (§6.1–6.3) with filters for game, market types, venue pair,
  relation, lens, period and `settlement_review`, kept in the URL. Pair rows
  link to the event terminal at that event.
- The coverage view (§6.4) is a strip above the panels.
- Values are displayed from the documents' fields; the site computes nothing.

## 11. Relationship to the draft `RESEARCH_CORPUS_SCALE_V1.md`

Its Part A (streaming the old Parquet tables, the exact delayed-fill
accumulator, summary v2) is replaced by this spec: the facts are per-event
fragments and every statistic is a view. Its Parts B and C were done by the
showcase. The draft is deleted when this spec is approved; its measurements are
kept in §8 and in `RESEARCH_EVENT_SHOWCASE_V1.md`.

## 12. Later, not in V1

- **Quote distance while quotes still overlap:** a replay lens that records,
  per related pair, the time-weighted gap between quotes and how often it is
  near the fee level. It needs book state, so it is a strategy, then a fact
  table here.
- **Delay survival by venue pair:** the full probe grid as a view (how much
  executed value survives each confirm and arrival delay). The `probes` table
  already supports it.
- **Tournament and league:** from Universe venue-event titles, once a structured
  source is specified.
- **Match phase:** from game state where it exists, beside the scheduled-start
  offset.
- **In-browser queries** over `facts/` (DuckDB-WASM), for ad hoc filters
  beyond the published views.
