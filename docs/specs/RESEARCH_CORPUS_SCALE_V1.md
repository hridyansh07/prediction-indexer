# Research at corpus scale: build, packs and site (V1)

> **Draft carried over (2026-10-22) as the starting point for the aggregate
> pipeline on `feat/research-aggregates`.** Part A (build, aggregates, report) is
> the part to develop here. Parts B and C (packs and site) are superseded by
> `RESEARCH_EVENT_SHOWCASE_V1.md` on `feat/research-showcase`.

Status: **proposed**. Extends [`RESEARCH_SITE_V1.md`](RESEARCH_SITE_V1.md)
§2, §3 and §5, [`RESEARCH_CORPUS_INPUTS_V1.md`](RESEARCH_CORPUS_INPUTS_V1.md),
and the research part of
[`STRATEGY_EXECUTION_REALISM_V1.md`](STRATEGY_EXECUTION_REALISM_V1.md).
Base: `feat/research-corpus-inputs` (30e87a0), plus two changes that are done
but not yet committed: the failed-commit choice and lazy context documents.

Part A makes the build finish on the whole corpus. Part B makes event packs
small enough for the browser. Part C makes the site open on aggregates, with
event and episode detail behind them.

## 0. Problem

`python -m replay.research build` cannot build corpus run2 (1,212 bundles), and
the site could not open what it produced. These were measured on this Mac
(16 GB), from the PI-DATA copy of run2.

| Measurement | Value |
|---|---|
| Corpus probe rows (full scan, 1,212 authoritative bundles) | 13,110,360 (9.87 GB of NDJSON); median 7,530 per bundle, p90 25,200, max 275,160 |
| Largest single lens file | 156,060 rows, 85.4 MiB (`cover_cross`, bundle_ecc7a37c) |
| Budget charge (`8192 + 16 × bytes`), largest lens / largest bundle | 2.59 GiB / 4.57 GiB; 85 lens files in 83 bundles exceed today's 512 MiB |
| Packs built, 10- / 30-bundle samples | 3 of 10 and 5 of 30; the rest fail with `research retained probe state budget` |
| bundle_97ac6140 alone (76,680 rows; budget lifted for the measurement) | 13 s, 1.1 GB peak, `pack=ok`, 248 MB output |
| bundle_ecc7a37c alone (275,160 rows, the corpus maximum) | 33 s, 2.5 GB peak, `pack=ok`, 322 MB output |
| bundle_97ac6140: `summary.json` / `viability.md` | 5.4 MB / 2.5 MB (15,245 lines) |
| …of which `pair_loss_comparisons` / `volatility` / `delayed_fills` rows | 8,340 / 2,352 / 4,160 |
| bundle_ecc7a37c overlays: `cross` / `cover_same` / `cover_cross` | 26.9 / 75.0 / 122.2 MB; probes are 92% of `cross` |
| Event ids shared by more than one bundle | none in run2 |
| Pack size | 2–322 MB per bundle; the full build should come near 100 GB, so it goes to PI-DATA |

Four defects:

1. **Retained state grows with the corpus.** The build keeps every row of every
   table for the whole build, and the cumulative probe reserve
   (`build.build`, `probe_budget.reserve`) runs out after about three typical
   bundles. Splitting into several builds does not help: 83 bundles exceed the
   per-lens charge on their own.
2. **The summary and report grow with the corpus.** `pair_loss_comparisons`
   and `volatility` are lists with a row per bundle and pair. At 1,212 bundles
   `summary.json` would be several GB, and the site loads it whole
   (`targeter-ui/src/client/research/research-corpus.tsx`).
3. **Overlays carry every probe.** Each overlay item carries all of its
   episode's probes (60 per filled episode: 2 sizings, 3 confirm delays,
   5 arrival delays and 2 sequencings). The default `cross` layer of a large
   event is 27 MB, against the 3 MB first-paint budget in `RESEARCH_SITE_V1`
   §5.4.
4. **The site has no execution-realism view.** The corpus view shows episode
   counts and modeled net only. Delayed-fill results exist only in
   `viability.md`, and an episode's probes are shown as one raw JSON value.

---

# Part A: build

## A1. Retained state model

Across events the build keeps only:

- one `events.parquet` row per event, as today;
- the streaming table writers (A2).

Every corpus statistic is computed in a second pass over the written tables (A3).

Within one event the existing per-event bounds stay:

- at most 1,000,000 probe rows;
- at most 128 MiB of source bytes;
- at most 1 MiB per line;
- the retained-probe charge, with its formula unchanged and its limit raised
  to **6 GiB**.

The 6 GiB limit applies per lens, as today, and also to the sum of one event's
lenses, replacing the cumulative reserve. The corpus maximum is 4.57 GiB
charged against 2.5 GB actually measured, so an event at the bound needs about
3.3 GB on a 16 GB machine.

The cumulative cross-event `ProbeBudget` is removed, because nothing it guarded
is retained any more. Exceeding a bound still records a visible `build_failed`
pack.

## A2. Streaming tables

Four tables stream: `episodes.parquet`, `probes.parquet`, `volatility.parquet`
and the new `pair_loss.parquet` (A4).

- Each is written with one `pyarrow.parquet.ParquetWriter`, opened in staging
  with the existing fixed writer options and schema.
- After each event's pack is written, that event's rows go into each table as
  **one row group** and are released.
- An event with no rows writes no row group. A table with no rows at all is
  still written, with its schema and zero rows.
- Row order is unchanged: chosen events in bundle-id order, and within an event
  today's order. So `pq.read_table(path)` equals today's table.
- Output stays byte-deterministic: the same inputs give the same bytes. It is
  not byte-identical to the one-shot V1 writer, because the row-group
  boundaries differ. Acceptance therefore compares table content (§8).
- `events.parquet`, `events.json` and `verify.json` are small and stay
  one-shot.
- File identities in the corpus manifest are computed over the final bytes, as
  today.

## A3. Second pass: summary and report from the written tables

After the last event, the builder closes the writers. It then computes
`summary.json` and `viability.md` by reading the staged tables back **one row
group at a time**, taking only the columns each statistic needs.

- **Episode statistics** (`tables.summarize` lens entries, `_breakdown`):
  - read `bundle_id`, `lens`, `kind`, `duration_ms`, `dedup_group`, `net`,
    `quantity`, `game`, `market_types` and `venue_pair` as Arrow columns;
  - sums run in today's row order, so float sums are identical;
  - medians take the group's full column, as today; one float per episode is
    small.
- **Delayed fills** (`realism.delayed_summaries`) become an exact incremental
  accumulator.
  - Key: `(lens, sizing, sequencing, confirm_ms, arrival_ms, value_unit,
    threshold_cents, group_by, group)`.
  - Each key holds:
    - the probe count and a status `Counter`;
    - the count with no decision edge;
    - the fill-ratio `Fraction` sum and its count;
    - a `Counter` of matched-set values, from which the exact median follows;
    - the value, leg-loss and net `Fraction` sums;
    - the resolved count;
    - per-event net state.
  - `positive_event_share` still groups by `event_id`, else `bundle_id`.
    Discovery records each event's `event_id`, read from the context and then
    dropped. An event's net for a key is finalized after the row group of its
    last chosen bundle. So net state is held only for events that still have
    bundles to come.
  - The output must equal `realism.delayed_summaries(all_rows)` exactly,
    including order.
- **Pair loss** (`realism.pair_loss_comparisons`): its key starts with
  `bundle_id`, so it is computed per event, joining that event's own volatility
  rows, and written to `pair_loss.parquet` as the event is built.

The accumulators are bounded by the number of keys, not rows. The largest bundle
has about 4,160 delayed-fill keys. The count grows with distinct games and
pairing classes, not with bundles. A bound of 65,536 keys fails the build
visibly if it is ever exceeded.

## A4. Summary and report contents

`summary.json` becomes `summary_version: 2` and keeps:

- `min_duration_ms`, `events`, `packs`;
- `lenses`, gaining the breakdowns of C1;
- `execution_realism.{version, evidence, delayed_fills}`.

It drops two per-bundle lists:

- `execution_realism.volatility`: the same rows are already in
  `volatility.parquet`.
- `execution_realism.pair_loss_comparisons`: moves to the new
  `pair_loss.parquet`. That table has one row per (bundle, lens, pair, sizing,
  sequencing, confirm_ms, arrival_ms, value_unit), with today's columns.

`viability.md` keeps every per-lens and delayed-fill section unchanged. Two
sections change from per-pair listings to corpus aggregates, each naming the
table that holds the detail:

- **Volatility:** per game and pair type, the number of pairs and the median
  and p90 of the 1 s and 3 s gap RMS. The detail is in `volatility.parquet`.
- **Gap volatility beside delayed-fill leg loss:** per lens and probe setting,
  pairs split into quartiles of the 1 s gap RMS, with edges taken from that
  lens's own pairs. Each quartile shows its resolved probes and the exact
  Σ `leg_loss_gross`. The detail is in `pair_loss.parquet`.

This replaces the "beside the same pairs" listing in
`STRATEGY_EXECUTION_REALISM_V1.md` with an aggregate. The per-pair join itself
is kept in `pair_loss.parquet`.

---

# Part B: packs

## B1. Probes leave the overlays

`overlays/<lens>.json` items keep every field except `detail.probes.items`.
Each item gains a `probes` stub instead:
`{state, reason, count, chunk}`.

- `count` is the item's number of probes.
- `chunk` names the probe chunk that holds them. It is null when there are no
  probes.

The overlay's top-level `probes` availability is unchanged. Without probes, the
`cross` overlay of bundle_ecc7a37c drops from 26.9 MB to about 2.1 MB.

## B2. Probe chunks

Probes are written to `probes/<lens>/<n>.json`, one file per 64 consecutive
overlay items in overlay order. That is about 700 KB per chunk, at the 11 KB of
probes per episode measured on bundle_ecc7a37c's `cross` overlay.

- Each chunk is `{chunk_version: 1, lens, items: [{id, probes: [...]}]}`.
- The probe rows are exactly today's `detail.probes.items`: the SDK fields plus
  the derived exact fields.
- The pack manifest lists every chunk with its byte length and SHA-256, the
  same as tiles.
- The pack version bumps. The site's strict reader rejects pack version 1, so a
  corpus is rebuilt rather than mixed.

---

# Part C: site

The corpus view opens on aggregates. Detail is one click away, and every
number in the detail adds up to the aggregate above it.

## C1. Data the site reads

- **`summary.json` v2**, from A4. Each `lenses[<lens>]` gains `breakdowns.game`,
  `breakdowns.market_type` and `breakdowns.venue_pair`. These are the A3 rows
  that `_breakdown` already prints into `viability.md`: episodes, dedup, events
  with at least one, ≥100 ms, net total and median quantity.
- **`events.json`** gains, for each economic lens, `<lens>_delayed_net`: the
  event's Σ (value − `leg_loss_gross`) at the headline probe setting (C2). It
  is `null` when the lens has no resolved probes.
- **Event packs**, from Part B. A probe chunk is fetched only when one of its
  episodes is selected.

## C2. Headline probe setting

`configs/research.json` gains a `headline_probe` setting:
`{sizing, confirm_ms, arrival_ms, sequencing, threshold_cents}`.

- The proposed default is `t10`, 500 ms, 500 ms, `simultaneous`, 1¢.
- The build rejects a setting outside the recorded probe policy grid.
- The site preselects this setting and can switch to any other recorded one,
  because `delayed_fills` holds all of them.

## C3. Corpus view (`/research`), default: Overview

1. **Corpus strip**, as today: version, inputs, events by state, packs, and
   superseded results by state.
2. **Lens scoreboard.** One row per economic lens, in two parts.
   - Episode columns:
     - events ok;
     - headline episodes per event, mean and median, per route or dedup;
     - share of events with at least one;
     - share of episodes at ≥100 ms;
     - Σ modeled net.
   - Delayed-fill columns, at the selected setting with `group_by` `all`:
     - probes resolved;
     - mean fill ratio;
     - Σ value;
     - Σ leg loss;
     - **Σ net after leg loss**;
     - positive-event share.
   - Setting selectors for sizing, confirm, arrival, sequencing and threshold
     (0, 1, 2 or 3¢). The modeled net is labelled "modeled, instant fill"; the
     delayed net is labelled "causal decision, delayed fill".
3. **Breakdown.** Pick a lens, then group by game, market type, venue pair,
   pairing class or `settlement_review`. Episode columns come from
   `lenses.breakdowns`; delayed-fill columns come from the matching
   `delayed_fills` groups. Market type and venue pair exist only on the episode
   side, so their delayed-fill cells show "—" with a tooltip.
4. **Distributions:** today's histograms, collapsed by default.

Every scoreboard or breakdown cell that counts events links to the Events tab,
pre-filtered (C4).

## C4. Events tab (detail)

This is today's events table. It adds:

- a `<lens> delayed net` column at the headline setting, sortable;
- filters set from the Overview: lens, game, and "has resolved probes";
- the filter in the URL (`?tab=events&lens=cross&game=dota_2`), so a filtered
  list can be shared and reloaded.

## C5. Event terminal (detail)

The terminal is unchanged except for the episode panel.

- The price chart, lens layers, tracks, merged episode list, cursor and
  playback stay as in `RESEARCH_SITE_V1` §5.3.
- **Probes table.** Selecting an episode fetches and verifies its chunk, then
  shows the episode's probes as a table instead of the JSON value. Columns are
  sizing, confirm, arrival, sequencing, status, decision sets, matched sets,
  fill ratio, value, leg loss and net after loss, with the unit. The row at the
  headline setting is highlighted. The table can filter by sizing and
  sequencing.
- A probe chunk failing verification shows an error state in the panel only.
  The chart and episode stay usable.

The terminal already shows price movement for an episode: selection zooms the
chart to the interval and highlights its books. So no separate episode list is
needed.

---

## 7. Not changed

- inputs and commit choice;
- `verify`;
- the price series, tiles, availability and game files of packs;
- every SDK reader and bound.

Bundles whose strategy readers need the `fix/implication-pair-bound` bounds
(bundle_991a64db, key f327fd58) are outside this spec. They build once that
branch lands; until then the bundle is a visible `build_failed`.

## 8. Tests and acceptance

1. **Streaming tables.** On the existing fixtures, each table read back equals
   the one-shot table. A zero-row table still has its schema. A failed event
   writes no row group.
2. **Exact accumulator.** A property-style fixture combines several bundles
   sharing one `event_id`, interleaved with others in bundle order, null edges,
   matched-set ties for the median, and all four thresholds. The accumulator
   must equal `delayed_summaries(rows)`.
3. **No cumulative retention.** A fixture build whose rows would exceed the old
   cumulative budget succeeds. A single event over the per-event charge still
   records `build_failed`.
4. **Probe chunks.** Joining the chunks back onto the overlay items gives
   exactly today's `detail.probes`. A chunk boundary falls at 64 items. A
   tampered chunk fails verification.
5. **Site, offline** (`node --test`): scoreboard values from a hand-authored
   summary v2; setting switching; breakdown group switching; Events-tab URL
   filters; the probes table from a chunk, including the headline-row
   highlight and the chunk error state.
6. **Real data, old vs new**, on the 30-bundle sample, outputs on PI-DATA:
   - Compare a V1 build, with the budget lifted for the comparison, against the
     new build.
   - Pack price series, tiles, availability and game files must be
     byte-identical.
   - Overlays plus chunks must equal the V1 overlays.
   - Parquet tables must be content-equal.
   - `delayed_fills` must be identical.
   - `viability.md` must be identical outside its two rewritten sections.
7. **Full corpus.**
   - Build every chosen run2 bundle; record wall time, peak memory and output
     size.
   - Every event is `pack=ok`, except bundle_991a64db if the bound branch has
     not landed, which must be a visible `build_failed`.
   - Run `verify`.
   - Then run `e2e:research` against the full build. Each event's first paint
     must stay within 3 MB decoded; report the largest event.

## 9. Work plan

| Step | Scope | Size |
|---|---|---|
| A | Streaming writers, second pass, exact accumulator, summary v2, `pair_loss.parquet`, two report sections, bounds | ~1 day, the largest piece |
| B | Probe chunks, pack version bump, manifest identities | ~½ day |
| C | Overview scoreboard and breakdowns, Events-tab URL filters and column, probes table with lazy chunks, tests and e2e | ~1–1½ days |
| Acceptance | 30-bundle comparison (~1 h), full build on PI-DATA (estimated 3–5 h), verify, e2e | ~½ day, mostly waiting |

A and B are Python changes in `replay/research` and can be done together. C
starts once a B-shaped sample build exists. It can begin against the 30-bundle
sample before the full build.
