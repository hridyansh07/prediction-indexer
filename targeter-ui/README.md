# Targeter observability UI

Read-only React/Vite UI for current Targeter selections, historical Event
Universe bundles, and recent Targeter decision evidence. The current targets
explorer is the landing page; detailed views are desktop-first.

The browser hydrates every view directly from the public Universe HTTPS API.
The UI does not list an archive, download
Targeter reports, decode Zstandard, stage private files, or hold cloud-storage
credentials. Event Universe owns report verification and lifecycle projection.

## Public build configuration

[`targeter-ui/.env.example`](.env.example) contains the non-secret examples:

```text
VITE_UNIVERSE_API_BASE_URL=https://34-182-18-247.sslip.io
VITE_REPLAY_SIWE_DOMAIN=<the exact domain in Universe replay.auth.siwe_domain>
VITE_REPLAY_SIWE_URI=<the exact canonical URI in Universe replay.auth.siwe_uri, including its trailing slash>
VITE_REPLAY_SIWE_STATEMENT=Sign in to Prediction Indexer.
VITE_REPLAY_SIWE_CHAIN_ID=1
VITE_REPLAY_FIXTURES=false # local visual-regression builds only
PORT=3000 # optional local static server
```

These values are public and embedded at build time. They must contain no token,
wallet key, signature, or other secret. The browser client validates closed
response schemas, bounds response sizes and polling, handles `Retry-After`, and
sends bearer sessions with `credentials: omit`. The closed session response is
stored in browser `localStorage` so a refresh can restore the wallet, role, and
expiry without another signature. Invalid, expired, signed-out, or rejected
sessions are removed immediately; session tokens must never be logged.

The targets and decisions views resolve the newest complete run through:

```text
GET /api/event-universe/v1/targeter/status?limit=5
```

TanStack React Query deduplicates in-flight browser requests. Status is fresh for
15 seconds and polls every minute; immutable run, bundle, selection, and history
responses are fresh for five minutes. Inactive list/run queries are garbage
collected after five minutes, while drawer-only details are discarded as soon as
the drawer closes. Nothing is persisted to browser storage.

Refreshes are GET-only. The status response contains only card state and the
current complete target summary. Current targets and decisions fetch the full
run on demand from:

```text
GET /api/event-universe/v1/targeter/runs/<run_id>
```

They use `current_complete_run.run_id` and render the run's compact embedded
event summaries. Full `GET /v1/events/<event_id>` detail is requested only when
the corresponding target drawer opens; a newer incomplete run cannot replace
the current target set. Indexed status is not proof of
`current.json` publication or splice/frame capture health; capture therefore
remains explicitly unverified. The UI uses the server's semantic counts and
never reinterprets raw Targeter reports.

History pages through grouped bundle summaries from `GET /v1/bundles`, retaining
at most eight 100-row pages, then loads the latest immutable detail and occurrence
timeline only when a bundle opens. Targets and decisions render at most 100 rows
per client-side page. Full event and bundle drawer details are not retained after
their drawer closes.

## Routes

- `/` — normalized events and selected markets from the newest complete run
- `/targets` — compatibility redirect to `/`
- `/history` — one grouped row per historically selected bundle
- `/decisions` — latest complete run's candidate decision funnel
- `/replay` — public Replay jobs workspace
- `/replay/jobs/:jobId` — public Replay progress, events, request, and audit detail
- `/replay/new` — authenticated desktop Replay request workflow
- `/replay/admin` — admin-only allowlist management
- `/replay/jobs/:jobId/output` — reserved Coming soon route
- `/research` — opens on the **Aggregates** tab (see below); `?tab=events` is the corpus view: a corpus strip and the events table from `events.json`; its filters are in the URL (`?tab=events&lens=cross&game=dota_2&state=ok&q=text`)
- `/research/events/:bundleId` — event terminal: chart, lens layers, episodes and a probes table

Replay production paths use Universe directly. URL fixture controls remain for
design regression coverage: `?auth=entry`, `?auth=expired`, list
`?view=loading|empty|error`, detail `?state=<job-status>`, new replay
`?fixture=true`, and admin `?state=loading|error|forbidden|ready`. Except for the
real sign-in entry route, these controls are disabled unless the explicit
test-only `VITE_REPLAY_FIXTURES=true` build flag is present. Never set that flag
in a production or Vercel environment.

The research pages read a `python -m replay.research build` output
([spec](../docs/specs/RESEARCH_EVENT_SHOWCASE_V1.md); pack_version 2 only). They
load `current.json`, then the corpus manifest, then each event manifest and file,
and check every byte against its manifest before showing it. Files ending in
`.zst` are sent as stored bytes with `Content-Encoding: zstd` and decoded by the
browser (Chrome 123+, Firefox 126+, Safari 26.3+), so they are checked against
their **logical** identity (SHA-256, length, LF count). Prices are not in the
build: a Web Worker streams the event's committed `transitions.ndjson.zst` from
`/results` through the Rust WASM module (`wasm/research-series`), which verifies
its identity and builds the overview and the 1 s / raw tiles. A failed check shows
an error for that file and draws nothing. Selecting an episode fetches its probe
chunk for the probes table. Nothing economic is computed in the browser.

Needs `rustup target add wasm32-unknown-unknown` and `wasm-bindgen-cli` 0.2.129.
`yarn build` and `yarn build:client` run `yarn build:wasm` first (`pkg/` for the
worker, `pkg-node/` for the e2e). Hosts that only run `build:client` (Vercel)
therefore need a Rust toolchain.

Local work: `RESEARCH_CORPUS_DIR` (the build output) is served read-only at
`/corpus`, `RESEARCH_RESULTS_DIR` (the corpus results root, the build's
`--results-root`) at `/results` and `RESEARCH_AGGREGATES_DIR` (a
`replay.research.aggregate` output) at `/aggregates` by `research-serve.ts`, which the Vite dev server
and the e2e share. GET/HEAD only; paths stay inside the root, are regular files and
have no symlink in any component.

```bash
RESEARCH_CORPUS_DIR=../.bench/research/out RESEARCH_RESULTS_DIR=<results root> \
  yarn workspace prediction-indexer-targeter-ui vite
```

`VITE_CORPUS_BASE_URL`, `VITE_RESULTS_BASE_URL` and `VITE_AGGREGATES_BASE_URL`
default to `/corpus`, `/results` and `/aggregates` in development. The research routes are lazy-loaded.

### Aggregates tab

The Aggregates tab ([spec](../docs/specs/RESEARCH_AGGREGATES_V1.md) §6, §10.1)
reads `current.json`, then `<version>/manifest.json`, then the view documents
under `views/`, and checks each file's SHA-256 and byte length against the
manifest before use (the same `verifyIdentity` as the corpus loader). A missing
`RESEARCH_AGGREGATES_DIR` shows a "no aggregates mounted" state; the Events tab is
unaffected. Panels: the coverage strip and population statement, sibling
disagreement classes (expand for `top_pairs`, each linking to the event
terminal; the large `sibling_pairs` view loads only on "Load all pairs"), edge by
period (day/week, uPlot charts, table; zero periods stay visible) and
disagreement duration by venue pair (`share_ge` thresholds as columns). The tab
and the filters (`ag_game`, `ag_types`, `ag_pair`, `ag_rel`, `ag_lens`,
`ag_kind`, `ag_period`, `ag_review`) live in the URL. Values are the documents'
display floats with the exact string in the tooltip; the site only filters and
sorts.

```bash
RESEARCH_CORPUS_DIR=... RESEARCH_RESULTS_DIR=... RESEARCH_AGGREGATES_DIR=<aggregate out> \
  yarn workspace prediction-indexer-targeter-ui vite
```

An opt-in end-to-end test builds the client and drives it in the system Chrome
(playwright-core, no browser download) against a real research build and a local
fixture Universe; it is not part of `yarn test`. It needs the `zstd` CLI:

```bash
RESEARCH_CORPUS_DIR=../.bench/research/out RESEARCH_RESULTS_DIR=<results root> \
  yarn workspace prediction-indexer-targeter-ui e2e:research
```

Set `RESEARCH_AGGREGATES_DIR` as well and it also drives the Aggregates tab
(panels render, a class expands, a top-pair link opens its event).

For every event it checks that the transitions request carried
`Content-Encoding: zstd` and verified, the chart is drawn within 3 s, every ok lens
layer loads, the first and last episode per lens select and load their probe chunk,
and there are no console or request errors; plus the cursor readouts, raw-tile
zoom, playback, 390 px layout and the existing routes. Readouts are compared with
documents from the Node build of the same WASM module fed the decoded file: an
independent run of the module, not a Python oracle. Screenshots and `report.json`
go to `E2E_OUTPUT` (default: a temporary directory); the summary reports the max
time to first chart and the largest transitions' stored and decoded bytes.

Legacy Event Universe and operations paths redirect to the corresponding new
routes.

## Vercel

Create the Vercel project from the repository root. [`vercel.json`](../vercel.json)
builds only the Vite client, serves `targeter-ui/dist`, and supplies the SPA
fallback. It has no API rewrite or function. The same file supplies the public
`VITE_UNIVERSE_API_BASE_URL` and `VITE_REPLAY_SIWE_*` production build values;
keep them exactly aligned with Universe when either deployment changes. No AWS,
S3, OIDC, archive-prefix, staging, decoder, or private-key variables belong in
Vercel.

## Local and orb operation

```sh
yarn install --frozen-lockfile
yarn workspace prediction-indexer-targeter-ui build
yarn workspace prediction-indexer-targeter-ui start
```

The optional Express server serves only `dist/` and `/healthz` on `PORT`; API
traffic still goes directly from the browser to Universe.

From the repository root, use `yarn lint`, `yarn typecheck`, `yarn test`, and
`yarn build`. Repository setup configures `.githooks/pre-commit`; it runs the
root lint gate before each commit.
