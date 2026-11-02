// Opt-in end-to-end test of the research site against a real research build.
//
//   RESEARCH_CORPUS_DIR=<replay.research build --out dir> \
//   RESEARCH_RESULTS_DIR=<the --results-root of that build> yarn e2e:research
// Optionally RESEARCH_AGGREGATES_DIR=<aggregate output> also drives the Aggregates tab.
//
// It builds the production client (vite build), serves it from a small static
// server together with the shared research mounts (research-serve.ts: /corpus is
// RESEARCH_CORPUS_DIR, /results is RESEARCH_RESULTS_DIR, `*.zst` sent as stored
// bytes with Content-Encoding: zstd) and a local fixture Event Universe at
// /universe-api, and drives the system Chrome through playwright-core. Nothing
// contacts a remote host. Screenshots and report.json go to E2E_OUTPUT (default:
// <tmp>/research-e2e). Exit status 1 on any failure.
//
// For EVERY event it checks that the transitions request carried
// `Content-Encoding: zstd` and verified, the chart is drawn within 3 s, every ok
// lens layer loads, the first and last episode of each lens select and load their
// probe chunk, and there are no console or request errors. The cursor-readout
// check compares the page with documents produced by the Node build of the SAME
// WASM module (wasm/research-series/pkg-node) from the decoded file. That is an
// independent run of the module, not an independent implementation: it is not a
// Python oracle.
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  writeFileSync,
} from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { chromium, type Browser, type Page } from 'playwright-core';
import { build } from 'vite';
import {
  handleMounts,
  mountsFromEnv,
  resolveInside,
  sendFile,
} from '../research-serve';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const UI = path.resolve(HERE, '..');
const REPO = path.resolve(UI, '..');
const CORPUS = process.env.RESEARCH_CORPUS_DIR
  ? path.resolve(process.env.RESEARCH_CORPUS_DIR)
  : '';
const RESULTS = process.env.RESEARCH_RESULTS_DIR
  ? path.resolve(process.env.RESEARCH_RESULTS_DIR)
  : '';
const AGGREGATES = process.env.RESEARCH_AGGREGATES_DIR
  ? path.resolve(process.env.RESEARCH_AGGREGATES_DIR)
  : '';
const OUTPUT = path.resolve(
  process.env.E2E_OUTPUT ?? path.join(tmpdir(), 'research-e2e'),
);
const PORT = Number(process.env.E2E_PORT ?? 4317);
const UNIVERSE_PORT = PORT + 1;
const BASE = `http://localhost:${PORT}`;
const FIRST_CHART_BUDGET_MS = 3000;

type Json = Record<string, any>;
const readJson = (file: string): Json => JSON.parse(readFileSync(file, 'utf8'));
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// ------------------------------------------------------------------ independent documents

// The Node build of the same WASM module as the page, plus the `zstd` CLI, produce
// the documents the page is compared with. The module is the same code, so this
// proves the page's wiring (worker, streaming, drawing), not the series logic itself.
const nodeRequire = createRequire(import.meta.url);
const WASM_NODE = path.join(
  UI,
  'wasm/research-series/pkg-node/research_series.js',
);

function zstdDecode(file: string): Buffer {
  return execFileSync('zstd', ['-dc', '-q', file], {
    maxBuffer: 2 * 1024 * 1024 * 1024,
  });
}
const readZst = (file: string): Json =>
  JSON.parse(zstdDecode(file).toString('utf8'));
const readZstLines = (file: string): Json[] =>
  zstdDecode(file)
    .toString('utf8')
    .split('\n')
    .filter((line) => line !== '')
    .map((line) => JSON.parse(line));

interface Oracle {
  overview: Json;
  minutes: number[];
  tile(kind: '1s' | 'raw', minute: number): Json;
}

/** The overview and tiles of an event, from the decoded committed transitions file. */
function oracleFor(pack: Json): Oracle {
  const { Series } = nodeRequire(WASM_NODE);
  const series = new Series(
    JSON.stringify({
      books: pack.books,
      scopes: pack.scopes,
      series_config: pack.series_config,
      identity: pack.transitions.logical,
    }),
  );
  const decoded = zstdDecode(path.join(RESULTS, pack.transitions.path));
  for (let at = 0; at < decoded.length; at += 1 << 20)
    series.push(decoded.subarray(at, at + (1 << 20)));
  const overview = JSON.parse(Buffer.from(series.finish()).toString('utf8'));
  const minutes: number[] = Array.from(series.tiles());
  return {
    overview,
    minutes,
    tile: (kind, minute) =>
      JSON.parse(Buffer.from(series.tile(kind, minute)).toString('utf8')),
  };
}

// ------------------------------------------------------------------ server

function startServer(dist: string): Promise<http.Server> {
  const mounts = mountsFromEnv();
  const server = http.createServer((request, response) => {
    const url = new URL(request.url ?? '/', BASE);
    if (url.pathname.startsWith('/universe-api/')) {
      const upstream = http.request(
        {
          host: '127.0.0.1',
          port: UNIVERSE_PORT,
          method: request.method,
          path: url.pathname.slice('/universe-api'.length) + url.search,
          headers: { ...request.headers, host: `127.0.0.1:${UNIVERSE_PORT}` },
        },
        (reply) => {
          response.writeHead(reply.statusCode ?? 502, reply.headers);
          reply.pipe(response);
        },
      );
      upstream.on('error', () => {
        response.statusCode = 502;
        response.end();
      });
      request.pipe(upstream);
      return;
    }
    // /corpus and /results: the shared mount. Plain files are gzipped here as a
    // production host would; `*.zst` is always sent as stored bytes.
    handleMounts(mounts, request, response, { gzip: true })
      .then(async (handled) => {
        if (handled) return;
        const asked = await resolveInside(dist, url.pathname);
        const file = asked.ok
          ? asked
          : await resolveInside(dist, '/index.html'); // SPA fallback
        if (!file.ok) {
          response.statusCode = 404;
          return response.end();
        }
        await sendFile(request, response, file.file, file.size, { gzip: true });
      })
      .catch(() => {
        response.statusCode = 500;
        response.end();
      });
  });
  return new Promise((resolve) =>
    server.listen(PORT, '127.0.0.1', () => resolve(server)),
  );
}

async function startUniverse(): Promise<ChildProcess> {
  const python = path.join(REPO, '.venv', 'bin', 'python');
  const child = spawn(
    python,
    [path.join(HERE, 'universe_fixture_server.py'), String(UNIVERSE_PORT)],
    {
      cwd: REPO,
      env: { ...process.env, PYTHONPATH: REPO },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  );
  let log = ''; // the access log is kept quiet and shown only if the server fails
  child.stderr!.on(
    'data',
    (chunk) => (log = (log + String(chunk)).slice(-4000)),
  );
  await new Promise<void>((resolve, reject) => {
    child.stdout!.on(
      'data',
      (chunk) => String(chunk).includes('listening') && resolve(),
    );
    child.on('exit', (code) =>
      reject(new Error(`fixture Universe exited ${code}\n${log}`)),
    );
  });
  return child;
}

// ------------------------------------------------------------------ helpers

interface Report {
  page: string;
  checks: { name: string; pass: boolean; detail?: unknown }[];
  problems: string[];
  [key: string]: unknown;
}

function watch(page: Page, report: Report) {
  page.on('console', (message) => {
    if (message.type() === 'error')
      report.problems.push(`console: ${message.text()}`);
  });
  page.on('pageerror', (error) =>
    report.problems.push(`pageerror: ${error.message}`),
  );
  page.on('requestfailed', (request) =>
    report.problems.push(
      `requestfailed: ${request.url()} ${request.failure()?.errorText ?? ''}`,
    ),
  );
  page.on('response', (response) => {
    if (response.status() >= 400)
      report.problems.push(`HTTP ${response.status()} ${response.url()}`);
  });
}

function check(report: Report, name: string, pass: boolean, detail?: unknown) {
  report.checks.push({
    name,
    pass,
    ...(detail === undefined ? {} : { detail }),
  });
  if (!pass)
    console.log(
      `  FAIL ${report.page} · ${name} ${detail === undefined ? '' : JSON.stringify(detail)}`,
    );
}

async function noErrorState(page: Page) {
  return (await page.locator('.error-state').count()) === 0;
}

function cents(atoms: number | null, scale: number): number | null {
  if (atoms === null) return null;
  const shift = scale - 2;
  return shift >= 0 ? atoms / 10 ** shift : atoms * 10 ** -shift;
}

function offset(ns: string | bigint, start: bigint) {
  return Number(BigInt(ns) - start) / 1e9;
}

async function setCursor(page: Page, t: number): Promise<number> {
  await page.evaluate((value) => {
    const input = document.querySelector<HTMLInputElement>(
      'input[aria-label="Cursor"]',
    )!;
    const setter = Object.getOwnPropertyDescriptor(
      HTMLInputElement.prototype,
      'value',
    )!.set!;
    setter.call(input, String(value));
    input.dispatchEvent(new Event('input', { bubbles: true }));
  }, t);
  await sleep(150);
  return cursorValue(page);
}

async function cursorValue(page: Page): Promise<number> {
  return Number(
    await page
      .locator('input[aria-label="Cursor"]')
      .getAttribute('data-cursor'),
  );
}

async function readLayers(page: Page) {
  return page.$$eval('.research-layers .lens-chip-wrap', (wraps) =>
    wraps.map((wrap) => {
      const button = wrap.querySelector('button')!;
      return {
        lens: wrap.getAttribute('data-lens') ?? '',
        disabled: button.disabled,
        on: button.getAttribute('aria-pressed') === 'true',
        text: (wrap as HTMLElement).innerText,
      };
    }),
  );
}

/** Click chips until exactly ``wanted`` layers are on. */
async function setLayers(page: Page, wanted: string[]) {
  for (const chip of await readLayers(page)) {
    if (chip.on === wanted.includes(chip.lens)) continue;
    const button = page.locator(
      `.lens-chip-wrap[data-lens="${chip.lens}"] button`,
    );
    await button.click();
    // A toggle reads the layers of the render it was clicked in: let this one land
    // before the next click (a heavy event re-renders slowly).
    await page.waitForFunction(
      ([lens, on]) =>
        document
          .querySelector(`.lens-chip-wrap[data-lens="${lens}"] button`)
          ?.getAttribute('aria-pressed') === String(on),
      [chip.lens, !chip.on] as const,
      { timeout: 15_000 },
    );
  }
  await page.waitForFunction(
    (names) =>
      [...document.querySelectorAll('.lens-track')]
        .map((t) => t.getAttribute('data-lens'))
        .join(',') === names.join(','),
    wanted,
    { timeout: 15_000 },
  );
  await sleep(150);
}

async function trackLenses(page: Page) {
  return page.$$eval('.lens-track', (tracks) =>
    tracks.map((t) => t.getAttribute('data-lens') ?? ''),
  );
}

async function listedEpisodes(page: Page) {
  return page.$$eval('.episode-list button', (rows) =>
    rows.map(
      (r) => `${r.getAttribute('data-lens')}:${r.getAttribute('data-episode')}`,
    ),
  );
}

/** The expected merged order: start time, then layer (pack lens) order, then file order. */
function mergedKeys(lenses: string[], overlays: Record<string, Json[]>) {
  return lenses
    .flatMap((lens, layer) =>
      overlays[lens].map((item) => ({
        key: `${lens}:${item.id}`,
        start: BigInt(item.start_ns),
        layer,
      })),
    )
    .sort((a, b) =>
      a.start !== b.start ? (a.start < b.start ? -1 : 1) : a.layer - b.layer,
    )
    .map((e) => e.key);
}

async function readout(page: Page) {
  return page.$$eval('table.readout tbody tr', (rows) =>
    rows.map((row) => ({
      book: Number(row.getAttribute('data-book')),
      bid:
        row.getAttribute('data-bid') === ''
          ? null
          : Number(row.getAttribute('data-bid')),
      ask:
        row.getAttribute('data-ask') === ''
          ? null
          : Number(row.getAttribute('data-ask')),
    })),
  );
}

const near = (a: number | null, b: number | null) =>
  a === null || b === null ? a === b : Math.abs(a - b) < 1e-9;

/** The grid point (overview or 1 s tiles, in time order) at or before t, from the grid documents alone. */
function gridExpected(grids: Json[], books: Json[], start: bigint, t: number) {
  let found: { grid: Json; index: number } | null = null;
  for (const grid of grids) {
    const bucket = Number(BigInt(grid.bucket_ns)) / 1e9;
    const s0 = offset(grid.start_ns, start);
    const e0 = offset(grid.end_ns, start);
    for (let i = 0; i < grid.buckets; i += 1) {
      const low = s0 + i * bucket;
      if ((low + Math.min(low + bucket, e0)) / 2 <= t)
        found = { grid, index: i };
    }
  }
  return books.map((book: Json) => {
    const series = found?.grid.books[book.book];
    if (!found || series.usable_ppm[found.index] === 0)
      return { book: book.book, bid: null, ask: null };
    return {
      book: book.book,
      bid: cents(series.bid.last[found.index], book.price_scale),
      ask: cents(series.ask.last[found.index], book.price_scale),
    };
  });
}

/** The raw state as of t from the raw tile JSON alone (initial state plus top rows). */
function rawExpected(
  tiles: Json[],
  books: Json[],
  scopes: Json[],
  start: bigint,
  t: number,
) {
  const state = new Map<
    number,
    {
      t: number;
      bid: number | null;
      ask: number | null;
      usable: boolean;
      end: number;
    }
  >();
  const ends = scopes.map((s) => offset(s.end_ns, start));
  const apply = (book: number, at: number, row: Json, scope: number) =>
    state.set(book, {
      t: at,
      bid: row.bid ? cents(Number(row.bid[0]), books[book].price_scale) : null,
      ask: row.ask ? cents(Number(row.ask[0]), books[book].price_scale) : null,
      usable: row.validity === 'usable',
      end: ends[scope],
    });
  tiles.forEach((tile, position) => {
    if (position === 0)
      for (const initial of tile.initial)
        apply(
          initial.book,
          offset(tile.start_ns, start),
          initial,
          initial.scope,
        );
    for (const row of tile.rows) {
      const at = offset(row.t_ns, start);
      if (row.type === 'top' && at <= t) apply(row.book, at, row, row.scope);
    }
  });
  return books.map((book) => {
    const s = state.get(book.book);
    const live = s && s.usable && t < s.end;
    return {
      book: book.book,
      bid: live ? s!.bid : null,
      ask: live ? s!.ask : null,
    };
  });
}

function compareReadout(actual: Json[], expected: Json[]) {
  const byBook = new Map(expected.map((e) => [e.book, e]));
  const wrong = actual.filter((a) => {
    const e = byBook.get(a.book);
    return !e || !near(a.bid, e.bid) || !near(a.ask, e.ask);
  });
  return {
    rows: actual.length,
    wrong: wrong
      .slice(0, 3)
      .map((w) => ({ ...w, expected: byBook.get(w.book) })),
  };
}

async function canvasInk(page: Page) {
  return page.evaluate(() => {
    const canvas = document.querySelector<HTMLCanvasElement>(
      '.research-chart canvas',
    );
    if (!canvas) return 0;
    const context = canvas.getContext('2d')!;
    const { data } = context.getImageData(0, 0, canvas.width, canvas.height);
    let colourful = 0;
    for (let i = 0; i < data.length; i += 16) {
      const [r, g, b, a] = [data[i], data[i + 1], data[i + 2], data[i + 3]];
      if (a > 0 && Math.max(r, g, b) - Math.min(r, g, b) > 60) colourful += 1;
    }
    return colourful;
  });
}

// ------------------------------------------------------------------ pages

async function corpusPage(
  browser: Browser,
  version: string,
  events: Json,
): Promise<Report> {
  const report: Report = { page: '/research', checks: [], problems: [] };
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  watch(page, report);
  await page.goto(`${BASE}/research?tab=events`);
  await page.waitForSelector('.research-table .row:not(.head)', {
    timeout: 30_000,
  });
  await page.waitForLoadState('networkidle');
  const rows = await page.locator('.research-table .row:not(.head)').count();
  check(
    report,
    'events table lists every event',
    rows === events.events.length,
    { rows },
  );
  check(
    report,
    'version shown',
    (await page.locator('.corpus-meta').innerText()).includes(version),
  );
  const strip = await page.locator('.corpus-strip').innerText();
  const withPage = events.events.filter((e: Json) => e.pack === 'ok').length;
  check(
    report,
    'corpus strip: inputs, events by state, events with a page, superseded',
    strip.toLowerCase().includes('inputs') &&
      strip.toLowerCase().includes('superseded') &&
      (await page.getByTestId('events-with-page').innerText()) ===
        String(withPage) &&
      (await page.getByTestId('events-by-state').innerText()).startsWith(
        String(events.events.length),
      ),
    { strip },
  );
  check(
    report,
    'no summary statistics or histograms',
    (await page.locator('.stat, .histogram').count()) === 0,
  );
  // Filters live in the URL: a shared link restores the filtered list.
  const lensNames = (events.lenses as Json[])
    .filter((l) => l.adapter === 'sdk_episodes')
    .map((l) => l.lens as string);
  const lens = lensNames.includes('cross') ? 'cross' : lensNames[0];
  const game = events.events.find(
    (e: Json) => typeof e.game === 'string',
  )?.game;
  const expectedRows = events.events.filter(
    (e: Json) => (!game || e.game === game) && e[`${lens}_state`] === 'ok',
  ).length;
  const shared = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  watch(shared, report);
  await shared.goto(
    `${BASE}/research?tab=events&lens=${lens}&game=${game}&state=ok`,
  );
  await shared.waitForSelector('.research-table .row:not(.head)', {
    timeout: 30_000,
  });
  const sharedRows = await shared
    .locator('.research-table .row:not(.head)')
    .count();
  const selects = await shared.$$eval('.research-filters select', (nodes) =>
    nodes.map((n) => (n as HTMLSelectElement).value),
  );
  check(
    report,
    '?lens=&game=&state= restores the filtered list',
    sharedRows === expectedRows &&
      selects.includes(lens) &&
      selects.includes(String(game)) &&
      selects.includes('ok'),
    { sharedRows, expectedRows, selects },
  );
  await shared.locator('.research-filters select').nth(1).selectOption('');
  check(
    report,
    'changing a filter updates the URL',
    !new URL(shared.url()).searchParams.has('game') &&
      new URL(shared.url()).searchParams.get('state') === 'ok',
    { url: shared.url() },
  );
  await shared.close();
  await page.locator('input.wide').fill('no-such-event');
  const hidden = await page
    .locator('.research-filters .muted.small')
    .last()
    .innerText();
  check(
    report,
    'filter reports hidden rows',
    hidden.includes(`${events.events.length} hidden`),
    { hidden },
  );
  check(
    report,
    'search is in the URL',
    new URL(page.url()).searchParams.get('q') === 'no-such-event',
  );
  await page.locator('input.wide').fill('');
  await page.screenshot({
    path: path.join(OUTPUT, 'research.png'),
    fullPage: true,
  });
  check(report, 'no error state', await noErrorState(page));
  await page.locator('.research-table .row.link').first().click();
  await page.waitForURL(/\/research\/events\//);
  check(report, 'row opens the terminal', true);
  await page.close();
  return report;
}

/** Select-time check of the probes panel against the chunk decoded independently. */
async function probesCheck(
  page: Page,
  report: Report,
  packDir: string,
  lens: string,
  label: string,
  item: Json,
) {
  const what = `${lens}: ${label.toLowerCase()} episode probes`;
  const ref = item.probes as Json;
  if (ref.state !== 'ok' || !ref.chunk) {
    const wanted = ref.state === 'ok' ? 'none' : 'unavailable';
    await page.waitForSelector(`.probes-panel[data-state="${wanted}"]`, {
      timeout: 15_000,
    });
    check(report, `${what}: panel says ${wanted}`, ref.count === 0);
    return;
  }
  await page
    .waitForSelector('.probes-panel[data-state="ready"]', { timeout: 30_000 })
    .catch(() => null);
  const state = await page.locator('.probes-panel').getAttribute('data-state');
  const line = readZstLines(path.join(packDir, ref.chunk)).find(
    (l) => l.id === item.id,
  );
  const expected: Json[] = line ? line.probes : [];
  const rows = await page.$$eval('.probes-table tbody tr', (trs) =>
    trs.map((tr) => [...tr.querySelectorAll('td')].map((td) => td.textContent)),
  );
  check(
    report,
    `${what}: chunk loaded, verified and shown`,
    state === 'ready' &&
      expected.length === ref.count &&
      rows.length === ref.count &&
      rows.every(
        (row, i) =>
          row[0] === expected[i].sizing &&
          row[1] === String(expected[i].confirm_ms) &&
          row[2] === String(expected[i].arrival_ms) &&
          row[3] === expected[i].sequencing &&
          row[4] === expected[i].status,
      ),
    { state, rows: rows.length, expected: expected.length, count: ref.count },
  );
  // The sizing filter narrows the table to that sizing's rows.
  const sizings = [...new Set(expected.map((p) => p.sizing as string))];
  if (sizings.length > 1) {
    await page.getByLabel('Sizing filter').selectOption(sizings[0]);
    const filtered = await page.locator('.probes-table tbody tr').count();
    check(
      report,
      `${what}: sizing filter`,
      filtered === expected.filter((p) => p.sizing === sizings[0]).length,
      { filtered },
    );
    await page.getByLabel('Sizing filter').selectOption('');
  }
  check(
    report,
    `${what}: no chunk error`,
    (await page.locator('.probes-error').count()) === 0,
  );
}

async function eventPage(
  browser: Browser,
  version: string,
  bundle: string,
): Promise<Report> {
  const packDir = path.join(CORPUS, version, 'events', bundle);
  const pack = readJson(path.join(packDir, 'manifest.json'));
  const oracle = oracleFor(pack);
  const overview = oracle.overview;
  const start = BigInt(pack.capture_start_ns);
  const report: Report = {
    page: `/research/events/${bundle}`,
    checks: [],
    problems: [],
  };
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1100 },
  });
  watch(page, report);
  const transfers: { url: string; encoded: number; decoded: number }[] = [];
  let firstPaintDone = false;
  const transitionsResponses: { status: number; headers: Json }[] = [];
  page.on('response', (response) => {
    if (response.url().endsWith(`/results/${pack.transitions.path}`))
      transitionsResponses.push({
        status: response.status(),
        headers: response.headers(),
      });
  });
  page.on('requestfinished', async (request) => {
    if (firstPaintDone) return;
    const url = decodeURIComponent(new URL(request.url()).pathname);
    if (!url.startsWith('/corpus/') && !url.startsWith('/results/')) return;
    const sizes = await request.sizes().catch(() => null);
    const name = url.split(`/events/${bundle}/`)[1];
    transfers.push({
      url,
      encoded: sizes ? sizes.responseBodySize + sizes.responseHeadersSize : 0,
      decoded: url.endsWith(pack.transitions.path)
        ? pack.transitions.logical.byte_length
        : name
          ? (pack.files[name]?.logical.byte_length ?? 0)
          : (sizes?.responseBodySize ?? 0),
    });
  });

  // First chart: the overview is drawn once the transitions stream has verified.
  const began = performance.now();
  await page.goto(`${BASE}/research/events/${bundle}`);
  await page.waitForSelector(
    '.research-plot[data-series="verified"] .research-chart canvas',
    { timeout: 60_000 },
  );
  const firstChartMs = Math.round(performance.now() - began);
  await page.waitForLoadState('networkidle');
  await sleep(300);
  firstPaintDone = true;
  const encoded = transfers.reduce((sum, t) => sum + t.encoded, 0);
  const decoded = transfers.reduce((sum, t) => sum + t.decoded, 0);
  const transitionsTransfer = transfers.find((t) =>
    t.url.endsWith(pack.transitions.path),
  );
  report.firstPaint = {
    firstChartMs,
    requests: transfers.length,
    transferBytes: encoded,
    decodedBytes: decoded,
    transitionsStoredBytes: pack.transitions.stored.byte_length,
    transitionsTransferBytes: transitionsTransfer?.encoded ?? 0,
    transitionsDecodedBytes: pack.transitions.logical.byte_length,
  };
  check(
    report,
    `time to first chart within ${FIRST_CHART_BUDGET_MS} ms`,
    firstChartMs <= FIRST_CHART_BUDGET_MS,
    report.firstPaint,
  );
  check(
    report,
    'transitions fetched once with Content-Encoding: zstd, stored length, and verified',
    transitionsResponses.length === 1 &&
      transitionsResponses[0].status === 200 &&
      transitionsResponses[0].headers['content-encoding'] === 'zstd' &&
      transitionsResponses[0].headers['content-length'] ===
        String(pack.transitions.stored.byte_length) &&
      (await page.locator('.research-plot').getAttribute('data-series')) ===
        'verified',
    transitionsResponses,
  );
  check(report, 'no error state after load', await noErrorState(page));
  const ink = await canvasInk(page);
  // Any coloured ink: sparse events (books pinned at 0 and 100) draw little.
  check(report, 'chart canvas is not blank', ink > 0, {
    colourfulSamples: ink,
  });
  // A hidden chart measures 0 wide; the tracks must not take a negative width.
  await page.evaluate(() => {
    document.querySelector<HTMLElement>('.research-chart')!.style.display =
      'none';
  });
  await sleep(300);
  await page.evaluate(() => {
    document.querySelector<HTMLElement>('.research-chart')!.style.display = '';
  });
  await sleep(300);
  const negative = report.problems.filter((p) => p.includes('negative value'));
  check(
    report,
    'hidden chart leaves no negative track width',
    negative.length === 0,
    negative.slice(0, 2),
  );
  const legend = await page.locator('.legend-entry').count();
  check(
    report,
    'legend count equals book count',
    legend === pack.books.length,
    { legend, books: pack.books.length },
  );
  await page.screenshot({
    path: path.join(OUTPUT, `${bundle}-wide.png`),
    fullPage: true,
  });

  // c) lens layers: one chip per lens; ok lenses switch on, the rest show their state.
  const chips = await readLayers(page);
  const lenses = Object.entries(pack.lenses as Record<string, Json>).filter(
    ([name]) => name !== 'profile',
  );
  const okNames = lenses
    .filter(([, l]) => l.state === 'ok' && l.overlay)
    .map(([n]) => n);
  const overlays: Record<string, Json[]> = Object.fromEntries(
    okNames.map((n) => [
      n,
      readZst(path.join(packDir, 'overlays', `${n}.json.zst`)).items as Json[],
    ]),
  );
  const enabled = chips.filter((c) => !c.disabled).map((c) => c.lens);
  check(
    report,
    'a chip per lens; exactly the ok lenses can be switched on',
    chips.length === lenses.length &&
      JSON.stringify(enabled) === JSON.stringify(okNames),
    { chips: chips.map((c) => c.lens), enabled, okNames },
  );
  const defaults = okNames.includes('cross') ? ['cross'] : okNames.slice(0, 1);
  check(
    report,
    'default layers: cross only',
    JSON.stringify(chips.filter((c) => c.on).map((c) => c.lens)) ===
      JSON.stringify(defaults) &&
      JSON.stringify(await trackLenses(page)) === JSON.stringify(defaults),
    { on: chips.filter((c) => c.on).map((c) => c.lens) },
  );
  for (const [name, state] of lenses.filter(([, l]) => l.state !== 'ok')) {
    const chip = chips.find((c) => c.lens === name);
    const reason = String(state.error ?? state.reason ?? '').slice(0, 40);
    check(
      report,
      `${name} chip disabled with its state and reason`,
      !!chip &&
        chip.disabled &&
        chip.text.toLowerCase().includes(state.state.replace('_', ' ')) &&
        chip.text.includes(reason),
      { chip },
    );
  }

  // Context labels: real title, market labels and the context's market status.
  if (pack.context === 'ok') {
    const heading = await page.locator('.research-heading h1').innerText();
    // A twin group shows its claim label once and its books by market id.
    const labels = await page.$$eval(
      '.legend-entry .legend-label, .legend-claim',
      (nodes) =>
        nodes.map((n) => (n.textContent ?? '').replace(/ · twins$/, '')),
    );
    check(
      report,
      'title and book labels come from the context, not the degrade path',
      heading === pack.title &&
        !heading.includes(bundle) &&
        pack.books.every((b: Json) => b.label !== b.instrument) &&
        labels.some((l) => pack.books.some((b: Json) => l === b.label)),
      { heading },
    );
    const statuses = await page.$$eval('.legend-entry', (entries) =>
      entries.map(
        (e) => e.querySelector('.market-status')?.textContent ?? null,
      ),
    );
    const wanted = pack.books
      .map((b: Json) => b.market_status)
      .filter((v: string | null) => v)
      .sort();
    check(
      report,
      "legend shows every book's market status",
      JSON.stringify(statuses.filter((v) => v).sort()) ===
        JSON.stringify(wanted),
      { statuses: [...new Set(statuses)] },
    );
  }

  // h) explicit states.
  const gameTrack = await page
    .locator('.research-tracks .track')
    .first()
    .innerText();
  if (pack.game_state.state !== 'ok')
    check(
      report,
      'game state shown explicitly',
      /No game-state source|Game state incomplete/.test(gameTrack),
      { gameTrack },
    );
  if (pack.context !== 'ok')
    check(
      report,
      'missing context notice shown',
      (await page.locator('.notice').count()) === 1,
    );

  // f) cursor readout against the Node-module documents at a few times. The full
  // view's tier follows its span (above 2 h the overview, to 10 min the 1 s tiles),
  // so the page is compared with the documents of the tier it is drawing.
  const end = offset(pack.capture_end_ns, start);
  const fullTier = end > 7200 ? 'overview' : end > 600 ? '1s' : 'raw';
  await page.waitForSelector(`.research-chart[data-tier="${fullTier}"]`, {
    timeout: 15_000,
  });
  const fullGrids = (kind: '1s' | 'raw') =>
    oracle.minutes.map((minute) => oracle.tile(kind, minute));
  const fullDocs =
    fullTier === 'overview' ? [overview] : fullGrids(fullTier as '1s' | 'raw');
  for (const fraction of [0.1, 0.5, 0.9]) {
    const t = await setCursor(page, end * fraction);
    const expected =
      fullTier === 'raw'
        ? rawExpected(fullDocs, pack.books, pack.scopes, start, t)
        : gridExpected(fullDocs, pack.books, start, t);
    const result = compareReadout(await readout(page), expected);
    check(
      report,
      `${fullTier} readout at ${(fraction * 100).toFixed(0)}% (Node module oracle)`,
      result.rows === pack.books.length && result.wrong.length === 0,
      result,
    );
  }

  // d) e) each ok lens alone: first and last episode; raw zoom around a short one.
  let zoomShot = false;
  for (const name of okNames) {
    const items = mergedKeys([name], overlays).map(
      (key) => overlays[name].find((i) => `${name}:${i.id}` === key)!,
    );
    await setLayers(page, [name]);
    if (!items.length) {
      check(
        report,
        `${name}: a layer with no episodes can be switched on`,
        (await listedEpisodes(page)).length === 0,
      );
      continue;
    }
    await page.waitForSelector('.episode-nav', { timeout: 15_000 });
    check(
      report,
      `${name}: overlay loaded, every episode listed`,
      (await listedEpisodes(page)).length === items.length &&
        (await noErrorState(page)),
      { listed: (await listedEpisodes(page)).length, items: items.length },
    );
    for (const [label, item] of [
      ['First', items[0]],
      ['Last', items[items.length - 1]],
    ] as const) {
      await page.locator('.episode-nav button', { hasText: label }).click();
      await page.waitForSelector('dl.episode');
      await probesCheck(page, report, packDir, name, label, item);
      const text = await page.locator('dl.episode').innerText();
      const missing = item.metrics
        .filter((m: Json) => !text.includes(`${m.value} ${m.unit}`))
        .map((m: Json) => m.name);
      check(
        report,
        `${name}: ${label.toLowerCase()} episode shows every metric with its unit`,
        missing.length === 0,
        { id: item.id.slice(0, 12), missing },
      );
    }
    // A short episode near the start, reached with the Next button, zooms below 10 min.
    const index = items
      .slice(0, 40)
      .findIndex((i) => Number(BigInt(i.end_ns) - BigInt(i.start_ns)) < 60e9);
    if (index >= 0) {
      const target = items[index];
      await page.locator('.episode-nav button', { hasText: 'First' }).click();
      for (let i = 0; i < index; i += 1)
        await page.locator('.episode-nav button', { hasText: 'Next' }).click();
      await page
        .waitForSelector('.research-chart[data-tier="raw"]', {
          timeout: 30_000,
        })
        .catch(() => null);
      const tier = await page
        .locator('.research-chart')
        .getAttribute('data-tier');
      const stepped = await page
        .locator('.research-chart')
        .getAttribute('data-stepped');
      check(
        report,
        `${name}: zoom under 10 min uses raw tiles drawn as steps`,
        tier === 'raw' && stepped === 'true',
        { tier, stepped },
      );
      check(
        report,
        `${name}: raw tiles verified (no error state)`,
        await noErrorState(page),
      );
      const tileNames: string[] = oracle.minutes.map(String);
      const t = await cursorValue(page);
      const span =
        Number(BigInt(target.end_ns) - BigInt(target.start_ns)) / 1e9;
      const pad = Math.max(2, span * 2);
      const view = [Math.max(0, t - pad), t + span + pad];
      const needed = tileNames.filter(
        (n) => Number(n) * 60 < view[1] && view[0] < Number(n) * 60 + 600,
      );
      const docs = needed.map((n) => oracle.tile('raw', Number(n)));
      const result = compareReadout(
        await readout(page),
        rawExpected(docs, pack.books, pack.scopes, start, t),
      );
      check(
        report,
        `${name}: raw readout at the episode start (Node module oracle)`,
        result.wrong.length === 0,
        result,
      );
      if (!zoomShot) {
        await page.evaluate(() => window.scrollTo(0, 0));
        await page.screenshot({
          path: path.join(OUTPUT, `${bundle}-zoomed.png`),
          fullPage: false,
        });
        zoomShot = true;
      }
      await page.locator('button', { hasText: 'Reset zoom' }).click();
      // The full view picks its tier by span (spec: above 2 h the overview, from
      // 2 h to 10 min the 1 s tiles, at most 10 min raw), so a shorter event is
      // back on 1 s tiles, not the overview.
      await page.waitForSelector(`.research-chart[data-tier="${fullTier}"]`, {
        timeout: 15_000,
      });
      check(
        report,
        `${name}: zoom back out to the full view (${fullTier})`,
        await noErrorState(page),
      );
    }
  }

  // k) layers stack and come off: cross + another lens, then cross off.
  const withEpisodes = okNames.filter((n) => overlays[n].length > 0);
  const second = withEpisodes.includes('multi')
    ? 'multi'
    : withEpisodes.find((n) => n !== 'cross');
  if (withEpisodes.includes('cross') && second) {
    const pair = okNames.filter((n) => n === 'cross' || n === second);
    await setLayers(page, pair);
    await page.locator('button', { hasText: 'Reset zoom' }).click();
    const listed = await listedEpisodes(page);
    const expectedPair = mergedKeys(pair, overlays);
    check(
      report,
      `cross + ${second}: one track per layer, every episode listed in time order`,
      JSON.stringify(await trackLenses(page)) === JSON.stringify(pair) &&
        JSON.stringify(listed) === JSON.stringify(expectedPair),
      { tracks: await trackLenses(page), listed: listed.length },
    );
    check(
      report,
      `cross + ${second}: shareable URL`,
      new URL(page.url()).searchParams.get('lenses') === pair.join(','),
      { url: page.url() },
    );
    await page
      .locator(`.episode-list button[data-lens="${second}"]`)
      .first()
      .click();
    await page.waitForSelector('dl.episode');
    const panel = await page.locator('dl.episode').innerText();
    check(
      report,
      `${second}: clicking a listed episode selects it`,
      panel.includes(pack.lenses[second].label),
    );
    await page.locator('button', { hasText: 'Reset zoom' }).click();
    await page.evaluate(() => window.scrollTo(0, 0));
    await sleep(300);
    await page.screenshot({
      path: path.join(OUTPUT, `${bundle}-layers.png`),
      fullPage: true,
    });
    // Turning the second layer off removes its track, its episodes and its selection.
    await setLayers(page, ['cross']);
    const afterOff = await listedEpisodes(page);
    check(
      report,
      `${second} off: its track, episodes and selection disappear`,
      JSON.stringify(await trackLenses(page)) === '["cross"]' &&
        afterOff.length === overlays.cross.length &&
        afterOff.every((k) => k.startsWith('cross:')) &&
        (await page.locator('dl.episode').count()) === 0,
      { afterOff: afterOff.length },
    );
    // Cross off with the other on: the cross overlay and episodes are gone.
    await setLayers(page, [second]);
    const crossOff = await listedEpisodes(page);
    check(
      report,
      `cross off: only ${second} remains`,
      JSON.stringify(await trackLenses(page)) === JSON.stringify([second]) &&
        crossOff.length === overlays[second].length &&
        crossOff.every((k) => k.startsWith(`${second}:`)),
      { crossOff: crossOff.length },
    );
    await page.evaluate(() => window.scrollTo(0, 0));
    await sleep(300);
    await page.screenshot({
      path: path.join(OUTPUT, `${bundle}-cross-off.png`),
      fullPage: true,
    });
    // A shared link restores the set, order-independent; the older ?lens= still works.
    const shared = await browser.newPage({
      viewport: { width: 1440, height: 1100 },
    });
    watch(shared, report);
    for (const [query, wanted] of [
      [`lenses=${[...pair].reverse().join(',')},bogus`, pair],
      [`lens=${second}`, [second]],
      ['lenses=', []],
    ] as const) {
      await shared.goto(`${BASE}/research/events/${bundle}?${query}`);
      await shared.waitForSelector('.research-layers', { timeout: 30_000 });
      await shared
        .waitForFunction(
          (names) =>
            [...document.querySelectorAll('.lens-track')]
              .map((t) => t.getAttribute('data-lens'))
              .join(',') === names.join(','),
          [...wanted],
          { timeout: 15_000 },
        )
        .catch(() => null);
      const on = (await readLayers(shared))
        .filter((c) => c.on)
        .map((c) => c.lens);
      check(
        report,
        `?${query} opens with ${wanted.join(',') || 'no layer'}`,
        JSON.stringify(on) === JSON.stringify(wanted) &&
          JSON.stringify(await trackLenses(shared)) === JSON.stringify(wanted),
        { on },
      );
    }
    await shared.close();
    await setLayers(page, ['cross']);
  }

  // g) playback.
  await page.locator('.research-playback label.check input').uncheck();
  const before = await setCursor(page, end * 0.2);
  await page.locator('.research-playback button', { hasText: 'Play' }).click();
  await sleep(1200);
  const playing =
    (await page.locator('.research-playback button').first().innerText()) ===
    'Pause';
  await page.locator('.research-playback button', { hasText: 'Pause' }).click();
  const paused = await cursorValue(page);
  await sleep(500);
  const still = await cursorValue(page);
  await page
    .locator('.research-playback button', { hasText: 'Next moment' })
    .click();
  await sleep(200);
  const jumped = await cursorValue(page);
  check(
    report,
    'playback starts, pauses, and next moment advances',
    playing && paused > before && still === paused && jumped > still,
    { before, paused, still, jumped },
  );

  // i) phone width.
  await page.setViewportSize({ width: 390, height: 844 });
  await sleep(500);
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - window.innerWidth,
  );
  const chartWidth = await page
    .locator('.research-chart canvas')
    .evaluate((c) => c.getBoundingClientRect().width);
  const playVisible = await page
    .locator('.research-playback button')
    .first()
    .isVisible();
  check(
    report,
    '390 px: no horizontal page scroll, chart and controls usable',
    overflow <= 0 && chartWidth > 200 && chartWidth <= 390 && playVisible,
    { overflow, chartWidth, playVisible },
  );
  await page.screenshot({
    path: path.join(OUTPUT, `${bundle}-phone.png`),
    fullPage: false,
  });

  check(
    report,
    'no console errors, exceptions or failed requests',
    report.problems.length === 0,
    report.problems.slice(0, 5),
  );
  await page.close();
  return report;
}

async function existingRoutes(browser: Browser): Promise<Report[]> {
  const reports: Report[] = [];
  for (const route of ['/', '/history', '/decisions', '/replay']) {
    console.log(`route ${route}`);
    const report: Report = { page: route, checks: [], problems: [] };
    const page = await browser.newPage({
      viewport: { width: 1440, height: 1000 },
    });
    watch(page, report);
    await page.goto(`${BASE}${route}`);
    await page.waitForLoadState('networkidle');
    await sleep(1500);
    check(
      report,
      'renders',
      (await page.locator('main').innerText()).trim().length > 0,
    );
    check(
      report,
      'no console errors, exceptions or failed requests',
      report.problems.length === 0,
      report.problems.slice(0, 5),
    );
    await page.close();
    reports.push(report);
  }
  return reports;
}

async function aggregatesPage(browser: Browser, events: Json): Promise<Report> {
  const report: Report = {
    page: '/research (aggregates)',
    checks: [],
    problems: [],
  };
  const aggregatePointer = readJson(path.join(AGGREGATES, 'current.json'));
  const excludedEvents = readJson(
    path.join(AGGREGATES, aggregatePointer.version, 'views/coverage.json'),
  ).coverage.excluded_events.events;
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  watch(page, report);
  await page.goto(`${BASE}/research`);
  await page.waitForSelector('[data-testid="agg-siblings"] tbody tr', {
    timeout: 30_000,
  });
  await page.waitForLoadState('networkidle');
  check(
    report,
    'the Aggregates tab is the default',
    (await page.locator('[role="tab"][aria-selected="true"]').innerText()) ===
      'Aggregates',
  );
  check(
    report,
    'about-this-data cards and population statement render',
    (await page.locator('[data-testid="agg-coverage"] .agg-card').count()) >=
      5 && (await page.locator('[data-testid="agg-population"]').count()) === 1,
  );
  check(
    report,
    'coverage details render as tables',
    (await page
      .locator('[data-testid="agg-coverage-details"] summary')
      .click()
      .then(() =>
        page.locator('[data-testid="agg-coverage-details"] table').count(),
      )) > 0,
  );
  check(
    report,
    'the default section is the classes',
    (await page.locator('[data-testid="agg-siblings"]').count()) === 1 &&
      !new URL(page.url()).searchParams.has('ag_view'),
  );
  // Switch through all six sections: each renders rows, a description, a
  // column guide, and only that section is visible. The URL carries the choice.
  const sections: [string, string, string][] = [
    ['Sibling disagreement', 'agg-siblings', ''],
    ['Sibling pairs', 'agg-pairs', 'pairs'],
    ['Edge by period', 'agg-edge', 'period'],
    ['Disagreement duration', 'agg-duration', 'duration'],
    ['Edge by phase', 'agg-phase', 'phase'],
    ['Edge by settlement', 'agg-settlement', 'settlement'],
  ];
  for (const [label, panel, view] of sections) {
    await page
      .locator('[data-testid="agg-switch"] button', { hasText: label })
      .click();
    await page.waitForSelector(`[data-testid="${panel}"] tbody tr`, {
      timeout: 60_000,
    });
    check(
      report,
      `${panel} renders rows, a description and a column guide`,
      (await page.locator(`[data-testid="${panel}"] tbody tr`).count()) > 0 &&
        (await page.locator('[data-testid="agg-desc"]').count()) === 1 &&
        (await page.locator('[data-testid="agg-guide"] dt').count()) > 0,
    );
    check(
      report,
      `${panel} is the only section shown`,
      (await page.locator('[data-testid="agg-desc"]').count()) === 1 &&
        (await page
          .locator(
            [
              'agg-siblings',
              'agg-pairs',
              'agg-edge',
              'agg-duration',
              'agg-phase',
              'agg-settlement',
            ]
              .filter((p) => p !== panel)
              .map((p) => `[data-testid="${p}"]`)
              .join(', '),
          )
          .count()) === 0,
    );
    check(
      report,
      `${panel} keeps ag_view=${view || '(default)'} in the URL`,
      new URL(page.url()).searchParams.get('ag_view') === (view || null),
    );
    check(
      report,
      `${panel} cells do not overflow their cell`,
      (await page.evaluate(
        (sel) =>
          [...document.querySelectorAll(`${sel} th, ${sel} td`)].filter(
            (c) => c.scrollWidth > c.clientWidth + 1,
          ).length,
        `[data-testid="${panel}"]`,
      )) === 0,
    );
    if (panel === 'agg-edge')
      check(
        report,
        'edge panel draws a chart',
        (await page.locator('[data-testid="agg-edge"] .u-over').count()) > 0,
      );
    if (panel === 'agg-phase') {
      await page
        .locator('[data-testid="agg-coverage-details"] summary')
        .click();
      // Full-page captures must start at the top so the fixed header stays there.
      await page.evaluate(() => window.scrollTo(0, 0));
      await page.screenshot({
        path: path.join(OUTPUT, 'aggregates-phase.png'),
        fullPage: true,
      });
      const guide = page.locator('[data-testid="agg-phase-guide"]');
      await guide.locator('summary').click();
      check(
        report,
        'all six phase definitions are present',
        (await guide.locator('dt').count()) === 6,
      );
    }
    if (panel === 'agg-settlement') {
      check(
        report,
        'real-payout headline and all late definitions render',
        (
          await page
            .locator('[data-testid="agg-settlement-headline"]')
            .innerText()
        ).includes('actual net (real payouts)') &&
          (await page.locator('[data-testid="agg-late-guide"] dt').count()) ===
            3,
      );
      await page.evaluate(() => window.scrollTo(0, 0));
      await page.screenshot({
        path: path.join(OUTPUT, 'aggregates-settlement.png'),
        fullPage: true,
      });
      await page.locator('a[href="#excluded-events"]').click();
      check(
        report,
        'voided-event link opens the full reason list',
        (await page
          .locator('#excluded-events')
          .evaluate((el) => (el as HTMLDetailsElement).open)) &&
          (await page.locator('#excluded-events tbody tr').count()) ===
            excludedEvents.length,
      );
      await page
        .locator('#excluded-events')
        .screenshot({ path: path.join(OUTPUT, 'aggregates-exclusions.png') });
      await page.locator('#excluded-events summary').click();
    }
  }
  await page.goto(`${BASE}/research?ag_view=settlement&ag_lens=cover_same`);
  await page.waitForSelector('[data-testid="agg-settlement"] tbody tr');
  await page.reload();
  await page.waitForSelector('[data-testid="agg-settlement"] tbody tr');
  check(
    report,
    'settlement strategy deep link survives reload',
    (
      await page
        .locator('[data-testid="agg-settlement"] tbody tr td:first-child')
        .allTextContents()
    ).every((text) => text === 'Same-venue implication cover'),
  );
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.screenshot({
    path: path.join(OUTPUT, 'aggregates-settlement-filtered.png'),
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  check(
    report,
    'settlement page fits phone width',
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth + 1,
    ),
  );
  await page.screenshot({
    path: path.join(OUTPUT, 'aggregates-settlement-phone.png'),
    fullPage: true,
  });
  await page.setViewportSize({ width: 1440, height: 1000 });
  // Deep-linked strategy filter survives reload and every phase row has that lens.
  await page.goto(`${BASE}/research?ag_view=phase&ag_lens=cover_same`);
  await page.waitForSelector('[data-testid="agg-phase"] tbody tr', {
    timeout: 30_000,
  });
  await page.reload();
  await page.waitForSelector('[data-testid="agg-phase"] tbody tr', {
    timeout: 30_000,
  });
  check(
    report,
    'phase deep link and strategy filter survive reload',
    new URL(page.url()).searchParams.get('ag_lens') === 'cover_same' &&
      (
        await page
          .locator('[data-testid="agg-phase"] tbody tr td:first-child')
          .allTextContents()
      ).every((label) => label === 'Same-venue implication cover'),
  );
  check(
    report,
    'phase money cells carry exact tooltips',
    (await page
      .locator('[data-testid="agg-phase"] tbody tr td:nth-child(5)')
      .first()
      .getAttribute('title')) !== null,
  );
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.screenshot({
    path: path.join(OUTPUT, 'aggregates-phase-filtered.png'),
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  check(
    report,
    'phase section has no horizontal page overflow at phone width',
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  );
  await page.screenshot({
    path: path.join(OUTPUT, 'aggregates-phase-phone.png'),
    fullPage: true,
  });
  const phaseScroll = page.locator('[data-testid="agg-phase"] .agg-scroll');
  check(
    report,
    'phone phase table scrolls to expose its final median column',
    await phaseScroll.evaluate((element) => {
      element.scrollLeft = element.scrollWidth;
      const last = element.querySelector('th:last-child')!;
      const outer = element.getBoundingClientRect();
      const column = last.getBoundingClientRect();
      return (
        element.scrollLeft > 0 &&
        column.left >= outer.left &&
        column.right <= outer.right + 1
      );
    }),
  );
  await page.screenshot({
    path: path.join(OUTPUT, 'aggregates-phase-phone-right.png'),
    fullPage: true,
  });
  await page.setViewportSize({ width: 1440, height: 1000 });
  // A deep link opens that section directly; back on the classes section the
  // pairs document is not requested until the section is opened.
  await page.goto(`${BASE}/research?ag_view=pairs`);
  await page.waitForSelector('[data-testid="agg-pairs"] tbody tr', {
    timeout: 60_000,
  });
  check(
    report,
    'ag_view=pairs opens the pairs section directly',
    (await page.locator('[data-testid="agg-pairs"]').count()) === 1,
  );
  await page.goto(`${BASE}/research`);
  await page.waitForSelector('[data-testid="agg-siblings"] tbody tr', {
    timeout: 30_000,
  });
  // Expand the first class and follow a top pair to its event page.
  await page
    .locator('[data-testid="agg-siblings"] button[aria-expanded]')
    .first()
    .click();
  await page.waitForSelector('[data-testid="agg-top-pairs"]');
  const link = page.locator('[data-testid="agg-top-pairs"] a').first();
  const hasTop = (await link.count()) > 0;
  check(report, 'an expanded class lists its top pairs', hasTop);
  if (hasTop) {
    const href = (await link.getAttribute('href')) ?? '';
    await link.click();
    await page.waitForURL(/\/research\/events\//);
    const bundle = decodeURIComponent(href.split('/').pop() ?? '');
    check(
      report,
      'the top-pair link opens that event',
      href === `/research/events/${bundle}`,
    );
    const known = events.events.find(
      (e: Json) => e.bundle_id === bundle && e.pack === 'ok',
    );
    if (known) {
      await page.waitForSelector('.research-chart', {
        timeout: 30_000,
      });
      check(
        report,
        'the event page has no error state',
        await noErrorState(page),
      );
    }
  }
  // Filters live in the URL: reload keeps them.
  await page.goto(`${BASE}/research?ag_period=week`);
  await page.goto(`${BASE}/research?ag_view=period&ag_period=week`);
  await page.waitForSelector('[data-testid="agg-edge"] tbody tr', {
    timeout: 30_000,
  });
  check(
    report,
    'the week period filter survives a reload',
    (await page
      .locator('select')
      .filter({ hasText: 'week' })
      .first()
      .inputValue()) === 'week',
  );
  check(
    report,
    'no console errors, exceptions or failed requests',
    report.problems.length === 0,
    report.problems.slice(0, 5),
  );
  await page.close();
  return report;
}

async function phoneCorpus(browser: Browser): Promise<Report> {
  const report: Report = {
    page: '/research (390 px)',
    checks: [],
    problems: [],
  };
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
  watch(page, report);
  await page.goto(`${BASE}/research?tab=events`);
  await page.waitForSelector('.research-table .row:not(.head)', {
    timeout: 30_000,
  });
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - window.innerWidth,
  );
  check(report, 'no horizontal page scroll', overflow <= 0, { overflow });
  await page.screenshot({
    path: path.join(OUTPUT, 'research-phone.png'),
    fullPage: false,
  });
  check(
    report,
    'no console errors, exceptions or failed requests',
    report.problems.length === 0,
    report.problems.slice(0, 5),
  );
  await page.close();
  return report;
}

// ------------------------------------------------------------------ main

async function main() {
  if (!CORPUS || !existsSync(path.join(CORPUS, 'current.json'))) {
    console.error(
      'Set RESEARCH_CORPUS_DIR to a replay.research build output (it must hold current.json).',
    );
    process.exit(2);
  }
  if (!RESULTS || !existsSync(RESULTS)) {
    console.error(
      'Set RESEARCH_RESULTS_DIR to the --results-root the corpus was built with.',
    );
    process.exit(2);
  }
  if (
    !existsSync(
      path.join(UI, 'wasm/research-series/pkg-node/research_series.js'),
    ) ||
    !existsSync(path.join(UI, 'wasm/research-series/pkg/research_series.js'))
  ) {
    console.error('Run `yarn build:wasm` first (yarn e2e:research does).');
    process.exit(2);
  }
  if (AGGREGATES && !existsSync(path.join(AGGREGATES, 'current.json'))) {
    console.error(
      'RESEARCH_AGGREGATES_DIR must hold current.json (a replay.research.aggregate output).',
    );
    process.exit(2);
  }
  mkdirSync(OUTPUT, { recursive: true });
  const pointer = readJson(path.join(CORPUS, 'current.json'));
  const manifestBytes = readFileSync(path.join(CORPUS, pointer.manifest_key));
  if (
    createHash('sha256').update(manifestBytes).digest('hex') !==
    pointer.manifest_sha256
  )
    throw new Error('corpus manifest does not match current.json');
  const version: string = pointer.version;
  const events = readJson(path.join(CORPUS, version, 'events.json'));
  // E2E_BUNDLES (comma-separated bundle ids) reruns a subset, e.g. a run's failures.
  const only = new Set(
    (process.env.E2E_BUNDLES ?? '').split(',').filter((id) => id),
  );
  const bundles = events.events
    .filter((e: Json) => e.pack === 'ok')
    .map((e: Json) => e.bundle_id as string)
    .filter((id: string) => only.size === 0 || only.has(id));
  const unknown = [...only].filter((id) => !bundles.includes(id));
  if (unknown.length) {
    console.error(
      `E2E_BUNDLES not in this build with a pack: ${unknown.join(', ')}`,
    );
    process.exit(2);
  }

  const dist = mkdtempSync(path.join(tmpdir(), 'research-dist-'));
  process.env.VITE_UNIVERSE_API_BASE_URL = `${BASE}/universe-api`;
  process.env.VITE_CORPUS_BASE_URL = '/corpus';
  process.env.VITE_RESULTS_BASE_URL = '/results';
  process.env.VITE_AGGREGATES_BASE_URL = '/aggregates';
  process.env.VITE_REPLAY_SIWE_DOMAIN = `localhost:${PORT}`;
  process.env.VITE_REPLAY_SIWE_URI = `${BASE}/`;
  process.env.VITE_REPLAY_SIWE_STATEMENT = 'Sign in to Prediction Indexer.';
  process.env.VITE_REPLAY_SIWE_CHAIN_ID = '1';
  await build({
    root: UI,
    configFile: path.join(UI, 'vite.config.ts'),
    logLevel: 'warn',
    build: { outDir: dist, emptyOutDir: true },
  });

  const universe = await startUniverse();
  const server = await startServer(dist);
  const browser = await chromium.launch({ channel: 'chrome', headless: true });
  const reports: Report[] = [];
  try {
    console.log(
      `research e2e · version ${version} · ${bundles.length} events · output ${OUTPUT}`,
    );
    reports.push(await corpusPage(browser, version, events));
    reports.push(await phoneCorpus(browser));
    if (AGGREGATES) {
      console.log('aggregates');
      reports.push(await aggregatesPage(browser, events));
    }
    for (const bundle of bundles) {
      console.log(`event ${bundle}`);
      reports.push(await eventPage(browser, version, bundle));
    }
    console.log('existing routes');
    reports.push(...(await existingRoutes(browser)));
  } finally {
    // The report is written before shutdown: after a long run, browser.close()
    // has been seen to never resolve, which used to lose the whole summary.
    writeFileSync(
      path.join(OUTPUT, 'report.json'),
      JSON.stringify(reports, null, 1),
    );
    console.log('closing the browser');
    const closed = await Promise.race([
      browser.close().then(() => true),
      sleep(30_000).then(() => false),
    ]);
    if (!closed)
      console.log('browser.close() did not finish in 30 s; exiting anyway');
    server.close();
    universe.kill();
  }
  let failed = 0;
  for (const report of reports) {
    const bad = report.checks.filter((c) => !c.pass);
    failed += bad.length;
    console.log(
      `${bad.length ? 'FAIL' : 'ok  '} ${report.page} · ${report.checks.length - bad.length}/${report.checks.length} checks${report.firstPaint ? ` · first chart ${(report.firstPaint as Json).firstChartMs} ms` : ''}`,
    );
  }
  const timed = reports.filter((r) => r.firstPaint);
  if (timed.length) {
    const first = (r: Report) => (r.firstPaint as Json).firstChartMs as number;
    const slowest = [...timed].sort((a, b) => first(b) - first(a))[0];
    const biggest = [...timed].sort(
      (a, b) =>
        (b.firstPaint as Json).transitionsDecodedBytes -
        (a.firstPaint as Json).transitionsDecodedBytes,
    )[0];
    console.log(
      `events ${timed.length} · max time to first chart ${first(slowest)} ms (${slowest.page}, budget ${FIRST_CHART_BUDGET_MS} ms)`,
    );
    console.log(
      `largest transitions: ${biggest.page} ${JSON.stringify(biggest.firstPaint)}`,
    );
  }
  console.log(failed ? `${failed} checks FAILED` : 'ALL CHECKS PASSED');
  process.exit(failed ? 1 : 0);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
