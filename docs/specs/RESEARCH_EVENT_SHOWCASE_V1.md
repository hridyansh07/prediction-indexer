# Research event showcase: streamed records and a WASM price series (V1)

Status: **proposed**. Extends [`RESEARCH_SITE_V1.md`](RESEARCH_SITE_V1.md)
§2, §5 and [`RESEARCH_CORPUS_INPUTS_V1.md`](RESEARCH_CORPUS_INPUTS_V1.md).
Branch: `feat/research-showcase`. Base: 5b49763, which is
`feat/research-corpus-inputs` (30e87a0) plus §1.

## 0. Goal, scope and decisions

**Goal.** Browse every run2 event locally:
- the event list;
- per event, the price chart with bid/ask bands;
- lens layers and the merged episode list;
- episode selection, which shows the price movement over the interval;
- the episode's probes.

There is no hosting, no storage cost, and no 100 GB pack build.

**Out of scope.** Parquet tables, `summary.json`, `viability.md` and every
corpus-level aggregate: episode statistics, delayed-fill summaries, volatility,
and pair-loss comparisons. These belong to a **separate aggregate pipeline**
run against the bundles (§9).

That code is preserved, not rewritten. Branch `feat/research-aggregates`
(worktree `.claude/worktrees/research-aggregates`) is cut from the same base
commit as this branch and keeps it intact:
- in `tables`: the Parquet schemas and writers, `summarize`, `viability`,
  `_breakdown` and the histograms;
- in `realism`: `probe_rows`, `delayed_summaries`, `pair_loss_comparisons` and
  `volatility_document`;
- their tests.

On this branch `build` stops calling that code and it is removed, so each
branch has one live version.

This branch keeps what the showcase needs:
- `realism.attach_probes`, `probe_detail` and `ProbeBudget`;
- `tables.episode_rows` and `events_index`, for the event index.

Fixes made later to shared modules (`inputs`, `files`, `overlays`, `metadata`,
`game`) are merged between the two branches, never re-implemented.

**Problem.** These were measured on a 16 GB Mac, with run2 read from PI-DATA.

| Measurement | Value |
|---|---|
| Corpus probe rows (full scan) | 13,110,360; median 7,530 per bundle, max 275,160 |
| Lens files over the 512 MiB per-lens probe charge | 85, in 83 bundles; largest charge 2.59 GiB, worst bundle 4.57 GiB |
| Packs built under today's cumulative budget | 3 of 10, 5 of 30 sample bundles |
| Worst bundle (ecc7a37c), built alone with the budget lifted | 33 s, 2.5 GB peak |
| ecc7a37c overlays `cross` / `cover_cross` | 26.9 / 122.2 MB; probes are 92% of `cross` |
| Committed transitions, 97ac6140 | 12 MB compressed, 150 MB decoded, 588k lines |
| A typical bundle's transitions | under 1 MB compressed, about 5 MB decoded |

**Decisions.**
1. **No custom server.** A read-only static mount serves two roots: the build
   output and the corpus results.
   - Files ending in `*.zst` are served with `Content-Encoding: zstd`. The
     browser decodes them natively with libzstd: Chrome 123+, Firefox 126+,
     Safari 26.3+ on macOS Tahoe.
   - `DecompressionStream("zstd")` has shipped in no browser, so it is not
     used.
2. **The browser streams committed records.** Prices come from each bundle's
   committed `profile/output/transitions.ndjson.zst`, never from a rebuilt
   copy. The build writes no `overview.json` and no `tiles/`.
3. **One series implementation, in Rust compiled to WASM.**
   - Rust, because the nanosecond timestamps (~1.7×10¹⁸) exceed what a
     JavaScript number holds exactly (2⁵³).
   - It must be byte-exact against `series.py`, whose writer is then retired.
4. **Economics stays in Python.** Overlays and probes, with their exact derived
   fields, come from the SDK readers. The browser decodes and displays them and
   computes nothing economic.
5. **Final gate:** the full-corpus e2e on the local static server, streaming the
   compressed records from PI-DATA (§7.5).

**Non-goals:**
- remote hosting or upload;
- a WASM or JavaScript zstd library;
- random access inside a zstd frame;
- browser-side economics;
- changing any committed corpus result or SDK reader.

## 1. Base changes (done, 5b49763)

- **Failed commits.** A successful commit (status `SUCCESS` or
  `GAME_STATE_UNAVAILABLE`) beats a committed failure.
  - This holds whatever the key order, with or without `--prefer-later`.
  - The failure is listed as `superseded_failed`.
  - A bundle with failed commits only stays a visible failure.
  - Verify over all 8 run2 keys, with the FAILED-only `8ea5660b` passed last:
    7,272/7,272.
- **Lazy contexts.** Discovery checks each context binding without keeping the
  parsed document. The build loads one event's documents at a time,
  re-checking the binding.
  - An 80-bundle verify drops from 3.7 GB to 0.39 GB.
  - Build output is byte-identical, apart from the new label.

## 2. Pipeline and how to run it

1. **Corpus runner** (done for run2): `python -m replay.corpus run SPEC`
   commits the per-bundle results with their `corpus_receipt.json`.
2. **Showcase build** (Python, one pass, per event):
   ```
   python -m replay.research build --prefer-later --results-root R KEY_DIR... --out OUT
   ```
   - Every `KEY_DIR` must sit under `R`. For run2, `R` is
     `/Volumes/PI-DATA/pi-corpus-run2`.
   - `OUT` holds small compressed per-event files, a few GB in all, on PI-DATA
     or the Mac.
   - Estimated time: 1–3 h for run2.
3. **Site:**
   ```
   RESEARCH_CORPUS_DIR=OUT RESEARCH_RESULTS_DIR=R yarn workspace prediction-indexer-targeter-ui vite
   ```
   Then open `/research`.
4. **Verify:** `python -m replay.research verify --prefer-later KEY_DIR...`, as
   today.

## 3. Build

### 3.1 Retained state and bounds

- Each event is built, written and released before the next. Across events the
  build keeps only each event's index row (§3.3) and its checks.
- The cumulative cross-event `ProbeBudget` reserve in `build.build` is
  removed. It guarded rows kept for Parquet and the summary, which this build no
  longer keeps.
- The per-lens retained-probe charge keeps its formula,
  `8192 + 16 × row bytes`. Its limit rises from 512 MiB to **6 GiB**, applied
  per lens and to the sum of one event's lenses. The corpus maximum is 4.57 GiB
  charged, for 2.5 GB measured.
- The other per-event bounds are unchanged: 1,000,000 probe rows, 128 MiB of
  source, 1 MiB per line.
- Exceeding a bound records a visible `build_failed` event. The build carries
  on and exits 1.
- bundle_991a64db (key f327fd58) needs the bounds in the unpushed branch
  `fix/implication-pair-bound`. Until that branch lands, it is an expected
  visible `build_failed`.

### 3.2 Per-event files, under `events/<bundle>/`

Every file except `manifest.json` is compressed with the shared encoder:
Zstandard level 3, checksum, one frame. The event manifest lists each file with
its logical and stored identities.

- **`manifest.json`.** Plain JSON; its own identity is in the corpus manifest.
  It holds:
  - the header, books, scopes, lenses and provenance, as today;
  - `transitions`: `{path, logical: {sha256, byte_length, records}, stored:
    {sha256, byte_length}}`. `path` is the committed file, relative to
    `--results-root`. The identities come from the profile manifest, and the
    build checks them against the corpus receipt.
  - `series_config`: `{max_buckets, tile_minutes}`, from
    `configs/research.json`.
- **`availability.json.zst`** and **`game.json.zst`**: today's content.
- **`overlays/<lens>.json.zst`**: today's items without `detail.probes.items`.
  - Each item gains `probes: {state, reason, count, chunk}`.
  - The overlay's top-level `probes` availability is unchanged.
- **`probes/<lens>/<n>.ndjson.zst`**: one chunk per 64 consecutive overlay
  items.
  - Each line is `{id, probes: [...]}`, carrying exactly today's
    `detail.probes.items`: the SDK fields plus the exact derived fields.
- **Not written:** `overview.json`, `tiles/` and `volatility.json`. Volatility
  is analysis and moves to the aggregate pipeline.
- **Version:** `pack_version` bumps, and the site's strict reader rejects older
  packs.

### 3.3 Corpus-level files

- **`current.json`** and the **corpus manifest**, as today: inputs, superseded
  results with their state, and each event's manifest identity.
- **`events.json`**: one index row per event, as today's `events_index`. These
  are per-event facts, not corpus aggregates:
  - title, game, date, venues, book and scope counts, context and game-state
    badges;
  - state and message;
  - per lens: state, error, episode count and headline count.
- **`verify.json`**: the checks, as today.

## 4. Static mount (dev and e2e)

One shared module, `targeter-ui/research-serve.ts`, is used by both the Vite
dev plugin (`vite.config.ts`, which today serves `/corpus` only) and the e2e
server (`e2e/research.e2e.ts`).

- **Roots:** `/corpus` serves `RESEARCH_CORPUS_DIR`; `/results` serves
  `RESEARCH_RESULTS_DIR`.
- **Read-only:** GET and HEAD only. A path must stay inside its root, be a
  regular file, and not be a symlink.
- **zstd files:** `*.zst` gets `Content-Encoding: zstd`, with `Content-Type`
  taken from the inner extension. The body is the stored bytes, never
  recompressed.
- **Everything else** is served plain, as today.

## 5. WASM series module (`targeter-ui/wasm/research-series`, Rust)

- **Input:** the decoded `transitions` stream as fetch chunks, plus the event
  manifest's books, scopes and `series_config`.
- **One pass**, which:
  - verifies the logical identity: streaming SHA-256, byte length and LF count;
  - validates rows exactly as `series.py` does: time order, capture span, book
    index, row type and safe integers;
  - keeps compact per-book columns for top-of-book state and trades;
  - builds the overview.
- **On zoom:** builds `1s` and `raw` tiles for any 10-minute window from the
  columns.
- **Output:** canonical JSON identical to `jsonio.dumps` of today's documents
  (UTF-8, sorted keys, compact, final LF). `research-chart.tsx` keeps its data
  model; only the loader changes.
- **Runtime:** a Web Worker. A failed identity or validation check returns an
  error and draws nothing.
- **Toolchain:** `rustup target add wasm32-unknown-unknown`, then
  `wasm-bindgen-cli`. There is no zstd decoder in the module. It is built by a
  `yarn` script, with the Cargo target dir under the global target dir.
- **One implementation.** `series.build_series` and its pack writer are removed
  once the parity gate (§7.4) passes. `series.profile_tables` stays, because
  the build reads the profile's books and scopes with it.

## 6. Site

### 6.1 Loading and integrity

- Today's identity chain is kept: `current.json` → corpus manifest → event
  manifest → each file.
- The browser receives decoded bytes, so each file is checked against its
  **logical** identity. Small files are hashed with `crypto.subtle`; transitions
  are hashed inside the WASM module.
- The build has already checked the stored identities against the corpus
  receipts.
- A mismatch shows an error state for that file. Nothing is drawn unverified.

### 6.2 Corpus view (`/research`): the event list

- Today's events table, filters and sorting, from `events.json`.
- The headline statistics and histograms that come from `summary.json` today
  are removed. A corpus strip takes their place: version, inputs, events by
  state, events with a page, and superseded results by state.
- Filters live in the URL (`?lens=cross&game=dota_2&state=ok`), so a filtered
  list can be shared and reloaded.

### 6.3 Event terminal

- **Unchanged from `RESEARCH_SITE_V1` §5.3:** the chart and its zoom tiers, the
  legend, tracks, stackable lens layers, the merged episode list, selection
  zoom (the price movement), cursor and playback.
- **Price data** now comes from the WASM module instead of pack tiles.
- **Probes table.** Selecting an episode fetches its chunk and shows its probes,
  replacing today's raw JSON value.
  - Columns: sizing, confirm, arrival, sequencing, status, decision sets,
    matched sets, fill ratio, value, leg loss and net after loss, with the
    unit.
  - Filters for sizing and sequencing.
  - A chunk error affects the panel only.
- **First paint, restated for local use:** time to first chart, at most 3 s for
  the largest event, reported by the e2e.

## 7. Tests and acceptance

1. **Python, offline:**
   - no cross-event retention, while a per-event overflow is still
     `build_failed`;
   - the probe chunks joined back give today's `detail.probes`;
   - a chunk boundary falls at 64 items;
   - `--results-root` containment;
   - the event manifest's `transitions` identities equal the profile manifest's
     and the receipt's.
2. **Rust, `cargo test`:**
   - golden fixtures: a hand-authored transitions stream with gaps, several
     scopes, trades and an unusable book;
   - the expected overview and tile bytes are generated once by `series.py`,
     before its writer is retired;
   - identity mismatches, and each row-validation failure.
3. **Site, `node --test`:** URL filters; the probes table and its chunk error
   state; an identity mismatch showing an error; the worker loader's tier
   choice.
4. **Parity gate on real data**, run once, before `series.py`'s writer is
   removed.
   - Four bundles: ecc7a37c (the worst), a typical one, one with unusable or
     out-of-scope books, and one with several scopes.
   - The WASM overview and every `1s` and `raw` tile must match today's pack
     files byte for byte.
5. **Final gate: the full corpus streamed locally.**
   - Build all of run2, recording wall time, peak memory and output size.
   - `verify` passes.
   - Run `e2e:research` against the full build, with `/results` streaming the
     committed `.zst` records from PI-DATA. For **every** event:
     - transitions are fetched with `Content-Encoding: zstd` and their logical
       identity is verified;
     - the chart is drawn;
     - every lens layer and probe chunk loads and verifies;
     - the first and last episodes can be selected;
     - there are no console or request errors.
   - Report the largest event's time to first chart and bytes transferred.
   - Every event passes, except bundle_991a64db, an expected `build_failed`
     until the bound branch lands.

## 8. Work plan

| Step | Scope | Size |
|---|---|---|
| 1 | Python build: drop Parquet, summary and report from `build`; per-event release; 6 GiB bound; compressed per-event files; probe chunks; `--results-root`; tests | ~1 day |
| 2 | Rust WASM series module, golden tests, parity harness | ~1 day |
| 3 | Shared static mount, worker loader, event list changes, probes table, tests | ~1–1½ days |
| 4 | Parity gate, full build, final e2e | ~½ day, mostly waiting |

Steps 1 and 2 are independent. Step 3 starts on a sample build made with step
1's output.

## 9. The separate aggregate pipeline (not in this spec)

It is built on `feat/research-aggregates`, starting from today's working
aggregate code and the draft `RESEARCH_CORPUS_SCALE_V1.md` on that branch. These
measurements are already gathered for its spec:

- The full build must not hold rows. It needs row groups per event and an exact
  incremental delayed-fill accumulator. Corpus probe rows total 13.1 M.
- `pair_loss_comparisons` and the volatility lists grow with every bundle and
  pair: 8,340 and 2,352 rows for a single bundle. They belong in tables, not in
  a summary the site loads.
- Every lens records the same probe grid: 2 sizings × 3 confirm delays ×
  5 arrival delays × 2 sequencings.
