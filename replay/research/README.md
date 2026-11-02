# Research packs

Builds the per-event files behind the `/research` site from committed corpus
results ([`replay/corpus`](../corpus/README.md)). It never runs a strategy and
imports no strategy runtime: it reads the outputs the corpus runner committed.
Specifications: [RESEARCH_SITE_V1](../../docs/specs/RESEARCH_SITE_V1.md) and
[RESEARCH_EVENT_SHOWCASE_V1](../../docs/specs/RESEARCH_EVENT_SHOWCASE_V1.md)
(this build is its §3). Prices are not built here: the site streams each bundle's
committed `transitions.ndjson.zst` (see "Event pack"). Corpus-level aggregates
are a separate stage, `aggregate` (see "Aggregates").

```bash
.venv/bin/python -m replay.research verify RESULTS/<key16> [RESULTS2/<key16> ...]
.venv/bin/python -m replay.research build  RESULTS/<key16> [...] --results-root RESULTS \
    --out .bench/research/out [--config configs/research.json] \
    [--game-state <local game-state archive root>]
```

- Pass key directories (`results_root/<corpus key[:16]>`). A bundle's single
  verified committed result wins regardless of input order. Multiple commits
  fail unless `--prefer-later` is supplied (on either `verify` or `build`), in
  which case the last **committed** input wins. Incomplete or invalid attempts
  never displace a commit; they remain `superseded_uncommitted` in the manifest
  with their key prefix. A successful commit always beats a
  committed failure (listed as `superseded_failed`); a bundle with failed commits
  only stays a visible failure. No commit anywhere remains an explicit
  uncommitted or receipt-invalid event.
- The CLI resolves key-directory arguments once with `Path.resolve()`. This
  canonicalizes symlinked results roots (including macOS `/var` → `/private/var`)
  before the strict reader checks for symlinked parents. Symlinks inside the
  resolved evidence tree still fail loudly with `regular output required`.
- Put `--out` on a POSIX filesystem supporting atomic rename and directory
  fsync, preferably the spare machine's WSL ext4, not an NTFS/shared mount.
  AppleDouble `._*` and `.DS_Store` files are ignored during discovery and
  identical-version comparison; other unexpected output files still fail.
- `build` requires `--results-root`, the directory the site serves read-only as
  `/results`. Every key directory must resolve strictly inside it, otherwise the
  command fails before reading or writing anything (exit 2). The root and the key
  directories are resolved first, so symlinked roots are fine.
- Inputs are read in place and never written. Output goes only to `--out`.
- `build` writes one content-addressed version, `OUT/<version>/`, and then replaces
  `OUT/current.json`. An identical rebuild reuses the version; a differing one
  under the same version fails rather than rewrite it.

Every corpus result becomes a row of `events.json` with an explicit state
(`ok`, `uncommitted`, `receipt_invalid`, `context_invalid`), and every lens an
explicit state (`ok`, `failed`, `excluded`, `not_run`) with its reason. Only an
event whose `profile` lens is `ok` gets a pack under `events/<bundle_id>/`.

The corpus level holds `manifest.json` (inputs, superseded results with their
state, each event manifest's identity, and the identities of `events.json` and
`verify.json`), `events.json` (one index row per event: title, game, date,
venues, counts, badges, states, and per lens state, error, episode count and
headline count) and `verify.json`. `current.json` is replaced last. There are no
Parquet tables, `summary.json` or `viability.md`.

## Event pack

Each event is built, written and released before the next. Across events the
build keeps only each event's index row and its checks, so memory follows the
largest event, not the corpus. Every file below except `manifest.json` is one
Zstandard frame written through the shared `encoder` (`encode_stream`: level 3,
checksum, no dictionary), streamed from the document's canonical bytes, so a
document is never held a second time as one `bytes`.

- `manifest.json` (plain): header, books, scopes, lenses, game-state status and
  provenance, plus
  - `transitions`: `{path, logical, stored}` of the committed
    `profile/output/transitions.ndjson.zst`. `path` is relative to
    `--results-root`; the identities are copied from the profile output's
    `manifest.json`, and `stored` must equal that file's row in the bundle's
    `corpus_receipt.json`, otherwise the event is `build_failed`.
  - `series_config`: `{max_buckets, tile_minutes}` from `configs/research.json`
    (`overview_max_buckets`, `tile_minutes`), for the browser's series module.
  - `files`: every other file by its physical name, each with
    `logical: {sha256, byte_length, records}` and `stored: {sha256, byte_length}`,
    the layout `Files` reads, so `Files(pack_dir, manifest).document("overlays/cross.json", limit)`
    verifies and decodes a pack file with the same strict reader.
  - There is no `overview` or `tiles`.
- `availability.json.zst`, `game.json.zst`: one canonical JSON document each.
- `overlays/<lens>.json.zst`: the lens's intervals. Each item keeps its `detail`
  but `detail.probes` is only `{state, reason}`; the rows are gone. Each item gains
  `probes: {state, reason, count, chunk}`, where `count` is its number of probe
  rows and `chunk` the pack-relative path of the chunk file holding them (null when
  there are none). The overlay's top-level `probes` availability is unchanged.
- `probes/<lens>/<n>.ndjson.zst`: chunk `n` covers overlay items
  `[64n, 64n + 64)`, in overlay order. One line per item that has probes:
  `{"id": <item id>, "probes": [...]}`, where `probes` is exactly what
  `detail.probes.items` held before chunking (the SDK fields plus the exact derived
  fields below). A chunk is written only if at least one of its items has probes.
  Joining a chunk line back as `detail.probes.items` (and dropping the item's
  `probes`) reproduces the previous overlay byte for byte.

`pack_version` is 2; the site's strict reader rejects older packs.

Group evidence is selected from its manifest by `replay.research.files.Files`.
It reads declared plain or `.zst` files, verifies logical identities and stored
frame identities through the shared encoder, and rejects missing, ambiguous or
undeclared evidence. Entity documents are bounded at 256 MiB; reasons and
summaries at 8 MiB. Streams are bounded per line without a decoded disk copy.
Summary and publication metadata keep their existing SDK layout outside the
file inventory; summaries bind through `summary_sha256`. The independent checker
shares this byte reader but recomputes chart buckets and overlays independently.
Events carry both `corpus_key` and `key_prefix`; an incomplete event inherits a
full key only when another verified receipt in its directory establishes it,
otherwise `corpus_key` stays null rather than inventing an identity.

Execution-realism evidence is carried per episode. Every episode has nullable
`pairing_class`, `settlement_review`, `stale_legs`, `edge_per_set` and `t10_value`
in its `detail`, plus `flags_state`. A legacy input lacking flags is explicitly
`unavailable`, rather than a healthy empty stale-leg list.

Probe rows preserve every SDK probe field, including nested decision walks, quote
ages and arrival/excess/unwind legs. The derived fields `matched_sets`,
`decision_sets`, `value_exact`, `leg_loss_gross_exact`, `decision_edge_per_set`,
`decision_edge_state` and `value_unit` use exact `step_contracts` and the
configured lens monetary scale (36 for the reference strategies). Native quantity
atoms and native leg costs are never treated as sets or common-unit money. Finite
values are canonical decimal strings; a nonterminating exact ratio uses reduced
`numerator/denominator` notation, for example `3.05 / 1067 = 61/21340`. Nothing
economic is computed in the browser.

An item's `probes.state` is `ok` or `unavailable` (with a reason for a legacy
input that did not record probes). The overlay's top-level `probes` records file
availability even with no episodes.

Probe ingestion checks the file identity, LF count, closed SDK row fields,
episode join and complete configured grid. Per event it admits at most 1,000,000
probe rows and 128 MiB of source bytes, with a 1 MiB line limit. Retained probe
state is bounded by a conservative 6 GiB charge (`8192 + 16 * canonical_row_bytes`
per derived row, which reserves room for decoded objects and group links). The
limit applies to each lens and to the sum of one event's lenses; nothing is
carried from one event to the next. Exceeding a bound records a visible
`build_failed` event (`pack_error` in `events.json`) and the build carries on and
exits 1; no rows are truncated. The corpus maximum is about 4.57 GiB charged
(bundle ecc7a37c, 275k probe rows). Bundles needing bounds beyond these remain
expected visible failures until their own change lands.

Results committed without `context/` (before the corpus runner kept it) still get
packs, marked `context: missing`: the title is the bundle id, books are labelled by
instrument, and no cross-venue twins are known.

Contexts may pin outcomes document version 1 or version 2. The strict preparation
reader validates version-2 execution terms, including their change-point order,
when research loads committed game state or a local game-state archive. Reading
either version preserves the committed context bytes and identities.

Discovery verifies every context binding but keeps no parsed context or game
state: a run2-sized corpus (1,212 contexts, ~1.6 MB each) held at once needed
~14 GB. `build` loads one event's documents, re-checking the binding, and
releases them once that event's pack and row are written.

Modules: `inputs` (discovery, attempts, lens states, context binding), `series`
(`profile_tables` only: the profile's books and scopes; the price series is built in
the browser by `targeter-ui/wasm/research-series`, byte-exact against the retired
Python writer on all 30 sample bundles), `overlays` (the SDK
episode adapter), `game` (windowed game facts), `metadata` (titles, books, twins),
`tables` (episode rows and the `events.json` index), `realism` (exact probe
derivation, the probe attach and its retained-state budget), `build` (the
version writer).

Tests: `.venv/bin/python -m unittest discover -s replay/tests -p 'test_research*.py'`.

## Aggregates

[RESEARCH_AGGREGATES_V1](../../docs/specs/RESEARCH_AGGREGATES_V1.md). A
separate stage after replay that reads the same committed results and writes
exact fact tables (Parquet) and cross-event view documents (JSON) for the
site's Aggregates tab.

```bash
.venv/bin/python -m replay.research aggregate --prefer-later --results-root RESULTS \
    RESULTS/<key16> [...] --out .bench/research/aggregates [--jobs 3] \
    [--config configs/research_aggregates.json]
.venv/bin/python -m replay.research aggregate-check .bench/research/aggregates/<version>
```

- `aggregate/extract.py` turns one event into rows of every table in
  `aggregate/facts.py`; `aggregate/select.py` counts one opportunity once
  (greedy, by execution at the reference probe, then depth).
- Each event's rows are a fragment under `OUT/fragments/<bundle>/<sha>/`, keyed
  by content (context, lens outputs, extractor and configuration), never by the
  corpus key, and reused on a rerun.
- `aggregate/views.py` builds the views; `scripts/research_aggregate_check.py`
  recomputes them independently from the Parquet facts and writes `check.json`.
- An event that fails a bound is a visible `extract_failed` row; the run exits 1.

Aggregate version 2 also streams the profile's top quotes to find each market's
decided time (the earliest book's final usable extreme-midpoint run). The event's
series decided time is the earliest series-moneyline market, across venues.
Defaults are midpoint ≥ 0.97 or ≤ 0.03 and a 10-minute leg-deciding window,
configured by `decided` in `configs/research_aggregates.json`. Exact Fraction
arithmetic includes one-sided quotes and threshold equality; unusable/no-side
rows do not reset a run. Only per-book run state is retained during that pass.

Episodes carry `phase`, `leg_decided_ns` and `seconds_to_series_decided_exact`.
Phase precedence is post-match, after-leg-decided, leg-deciding, pre-match,
in-play; only an unavailable profile gives undetermined. These are retrospective
quote tags, not official match-end facts. Selection and the settlement-review
flag are unchanged. `edge_by_phase` groups selected net by lens × pairing class
× phase, with flagged net separate from unflagged net/execution; its medians and
counts include review episodes. The site's **Edge by phase** section
(`ag_view=phase`) reads the view, with a strategy filter and phase definitions.
Coverage includes `events_by_series_decided_state`.

`aggregate-check` independently recomputes episode phases from the facts as well
as all views. For an independent streaming audit of the decided times themselves:

```bash
PYTHONPATH=. .venv/bin/python scripts/research_decided_spotcheck.py \
    .bench/research/aggregates/<version> RESULTS/<key16> [...] \
    --sample 40 --seed 7 [--bundle <bundle_id>]
```

It emits JSON with the checked bundles and all market/series mismatches, and
exits 1 for any mismatch. Inputs are read-only. Aggregate version 2 writes new
fragments and a new version; older aggregate versions remain untouched.

### Exchange payouts and voided events

Add `--settlements PULL_DIR` to `aggregate` to reprice with real exchange
payouts and exclude whole bundles with a voided series market or any recorded
episode leg on a voided market, including unselected gross legs. Facts are
preserved; all views and their denominators drop excluded events. Coverage
lists every excluded event and reason, plus kept market counts by venue/state.
The new facts are joined after extraction, so existing fragments are reused.
Without the flag, output and version IDs remain byte-identical.

```bash
.venv/bin/python -m replay.research aggregate --prefer-later --results-root RESULTS \
    RESULTS/<key16> [...] --out .bench/research/aggregates --settlements PULL_DIR
.venv/bin/python -m replay.research aggregate-check .bench/research/aggregates/<version> \
    --settlements PULL_DIR
```

The pull directory must contain `manifest.ndjson`, every listed response file,
and the required `limitless-slugs.json` object (numeric market-ID strings mapped
to sorted subscription-slug lists). Missing/malformed sidecars, missing or extra
files, duplicate paths and hash/length mismatches fail validation. AppleDouble
`._*` and `.DS_Store` are ignored. Only status-200 responses are interpreted.
Both manifest and sidecar SHA-256 identities are recorded in `inputs.settlements`.
The checker independently normalizes this same raw input and reconstructs the
settlement tables and all filtered views.

The separate public read-only pull command is:

```bash
.venv/bin/python scripts/research_settlements_pull.py FACTS_DIR RESULTS_ROOT NEW_OUT_DIR
```

It refuses an existing output directory, writes verbatim bodies with a manifest
and the required sidecar, obtains Limitless slugs from context subscription_ids,
and paces requests at 1.2 seconds with retry/backoff for 429/5xx. Aggregate and
tests never invoke it; aggregation is fully offline against an existing pull.

Settlement-enabled documents use view version 3. **Edge by settlement**
(`ag_view=settlement`) groups selected net by lens × pairing class × phase ×
late, including review episodes. Actual net is
`net + (real payout per set − 1) × quantity`, summed only for settled-normal
episodes; a cover can pay more than $1. The official end is the earliest settled
Kalshi series-market close, never Polymarket's resolution timestamp. Late is
`before_decided` outside post-match/after-leg-decided phases, otherwise
`late_open` before/without an official end or `after_official_end` at/after it.
Phase rows keep unflagged and review actual net separate. The site shows actual
beside paper net and links to the excluded-event list. These are modeled
opportunities, not claims of executed profit. Full definitions are in spec §6.8.
