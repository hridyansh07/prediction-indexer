import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {
  appendFileSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import {
  AggregatesUnavailable,
  describeCoverage,
  distinct,
  EMPTY_FILTERS,
  filterRows,
  formatValue,
  loadAggregates,
  loadView,
  parseAggregateFilters,
  parseTab,
  populationStatement,
  sortRows,
  withAggregateFilters,
  withTab,
  type FetchBytes,
  type Row,
} from '../src/client/research/aggregates-model.js';
import { IdentityError } from '../src/client/research/research-model.js';
import { handleMounts, mountsFromEnv } from '../research-serve.js';
import {
  views,
  VERSION,
  writeAggregatesFixture,
} from './aggregates-fixture.js';

function fixture() {
  const dir = mkdtempSync(path.join(tmpdir(), 'research-aggregates-'));
  writeAggregatesFixture(dir);
  const fetchBytes: FetchBytes = async (p) => {
    try {
      return new Uint8Array(readFileSync(path.join(dir, p.split('?')[0])));
    } catch {
      throw new AggregatesUnavailable(`${p}: HTTP 404`);
    }
  };
  return { dir, fetchBytes };
}

// ------------------------------------------------------------------ loader

test('the loader verifies the manifest and every view against its identity', async () => {
  const { dir, fetchBytes } = fixture();
  try {
    const aggregates = await loadAggregates(fetchBytes);
    assert.equal(aggregates.pointer.version, VERSION);
    for (const name of [
      'sibling_disagreement',
      'sibling_pairs',
      'edge_by_period',
      'disagreement_duration_by_venue_pair',
      'coverage',
    ] as const) {
      const doc = await loadView(fetchBytes, aggregates, name);
      assert.equal(doc.view, name);
      assert.equal(doc.view_version, 1);
    }
    const coverage = await loadView(fetchBytes, aggregates, 'coverage');
    assert.ok(
      populationStatement(coverage.population)?.startsWith('Events selected'),
    );
  } finally {
    rmSync(dir, { recursive: true });
  }
});

test('a tampered view is rejected, by hash and by length', async () => {
  const { dir, fetchBytes } = fixture();
  try {
    const aggregates = await loadAggregates(fetchBytes);
    const file = path.join(dir, VERSION, 'views/edge_by_period.json');
    const original = readFileSync(file);
    // Same length, different bytes.
    const flipped = Buffer.from(original);
    flipped[flipped.indexOf(0x31)] = 0x32;
    writeFileSync(file, flipped);
    await assert.rejects(
      loadView(fetchBytes, aggregates, 'edge_by_period'),
      (e: Error) => e instanceof IdentityError && /SHA-256/.test(e.message),
    );
    // Different length.
    writeFileSync(file, original);
    appendFileSync(file, ' ');
    await assert.rejects(
      loadView(fetchBytes, aggregates, 'edge_by_period'),
      (e: Error) =>
        e instanceof IdentityError && /bytes, manifest says/.test(e.message),
    );
    // Untouched views still load.
    await loadView(fetchBytes, aggregates, 'coverage');
  } finally {
    rmSync(dir, { recursive: true });
  }
});

test('a tampered manifest is rejected against current.json', async () => {
  const { dir, fetchBytes } = fixture();
  try {
    appendFileSync(path.join(dir, VERSION, 'manifest.json'), ' ');
    await assert.rejects(loadAggregates(fetchBytes), IdentityError);
  } finally {
    rmSync(dir, { recursive: true });
  }
});

test('a view the manifest names with another path, or a wrong document, is refused', async () => {
  const dir = mkdtempSync(path.join(tmpdir(), 'research-aggregates-'));
  try {
    // The sibling_pairs file really holds another view.
    writeAggregatesFixture(dir, {
      sibling_pairs: { ...(views().edge_by_period as object) },
    });
    const fetchBytes: FetchBytes = async (p) =>
      new Uint8Array(readFileSync(path.join(dir, p.split('?')[0])));
    const aggregates = await loadAggregates(fetchBytes);
    await assert.rejects(
      loadView(fetchBytes, aggregates, 'sibling_pairs'),
      AggregatesUnavailable,
    );
    const moved = {
      ...aggregates,
      manifest: {
        ...aggregates.manifest,
        views: {
          ...aggregates.manifest.views,
          coverage: {
            ...aggregates.manifest.views.coverage,
            path: '../x.json',
          },
        },
      },
    };
    await assert.rejects(
      loadView(fetchBytes, moved, 'coverage'),
      AggregatesUnavailable,
    );
  } finally {
    rmSync(dir, { recursive: true });
  }
});

test('an unmounted aggregates dir is "unavailable", not an integrity error', async () => {
  const none: FetchBytes = async (p) => {
    throw new AggregatesUnavailable(`${p}: HTTP 404`);
  };
  await assert.rejects(loadAggregates(none), AggregatesUnavailable);
  const html: FetchBytes = async () =>
    new TextEncoder().encode('<!doctype html>');
  await assert.rejects(loadAggregates(html), /not JSON/);
});

// ------------------------------------------------------------------ URL

test('aggregate filters and the tab round-trip through the URL', () => {
  const filters = {
    game: 'cs2',
    types: ['series_moneyline', 'map_winner+series_moneyline'],
    pair: 'kalshi+polymarket',
    relation: 'twin',
    lens: 'cross',
    kind: 'net',
    period: 'week' as const,
    review: true,
  };
  const written = withAggregateFilters(
    new URLSearchParams('tab=events&lens=cross'),
    filters,
  );
  assert.equal(written.get('tab'), 'events');
  assert.equal(written.get('lens'), 'cross'); // events filters untouched
  assert.deepEqual(
    parseAggregateFilters(new URLSearchParams(written.toString())),
    filters,
  );
  const cleared = withAggregateFilters(written, EMPTY_FILTERS);
  assert.equal(cleared.toString(), 'tab=events&lens=cross');
  assert.deepEqual(parseAggregateFilters(cleared), EMPTY_FILTERS);

  assert.equal(parseTab(new URLSearchParams('')), 'aggregates');
  assert.equal(parseTab(new URLSearchParams('tab=events')), 'events');
  assert.equal(parseTab(new URLSearchParams('tab=bogus')), 'aggregates');
  assert.equal(
    withTab(new URLSearchParams('ag_game=cs2'), 'events').toString(),
    'ag_game=cs2&tab=events',
  );
  assert.equal(
    withTab(
      new URLSearchParams('tab=events&ag_game=cs2'),
      'aggregates',
    ).toString(),
    'ag_game=cs2',
  );
});

// ------------------------------------------------------------------ filters

const rowsOf = (name: string) => (views()[name] as { rows: Row[] }).rows;

test('filters apply to the fields a view carries', () => {
  const classes = rowsOf('sibling_disagreement');
  const f = (patch: object) => ({ ...EMPTY_FILTERS, ...patch });
  assert.equal(filterRows(classes, f({})).length, 3);
  assert.deepEqual(
    filterRows(classes, f({ game: 'lol' })).map((r) => r.game),
    ['lol'],
  );
  assert.equal(
    filterRows(classes, f({ types: ['series_moneyline'] })).length,
    2,
  );
  assert.equal(filterRows(classes, f({ relation: 'sibling' })).length, 1);
  assert.equal(filterRows(classes, f({ review: true })).length, 1);
  assert.equal(filterRows(classes, f({ pair: 'nope' })).length, 0);

  const pairs = rowsOf('sibling_pairs');
  // `lens` matches within a pair row's `lenses` list.
  assert.deepEqual(
    filterRows(pairs, f({ lens: 'multi' })).map((r) => r.bundle_id),
    ['b-beta', 'b-gamma'],
  );
  assert.deepEqual(
    filterRows(pairs, f({ relation: 'twin', review: true })).map(
      (r) => r.bundle_id,
    ),
    ['b-alpha'],
  );

  const edge = rowsOf('edge_by_period');
  assert.equal(filterRows(edge, f({})).length, 4); // day by default
  assert.equal(filterRows(edge, f({ period: 'week' })).length, 1);
  // The zero row is kept: an empty period stays visible.
  const zero = filterRows(edge, f({ types: ['series_moneyline'] })).find(
    (r) => r.net_selected === 0,
  );
  assert.ok(zero);

  const dur = rowsOf('disagreement_duration_by_venue_pair');
  assert.equal(filterRows(dur, f({ lens: 'all' })).length, 2);
  assert.equal(filterRows(dur, f({ lens: 'all', kind: 'net' })).length, 1);
  assert.deepEqual(distinct(classes, 'relations'), ['sibling', 'twin']);
  assert.deepEqual(distinct(classes, 'game'), ['cs2', 'lol']);
});

test('sorting keeps null last in both directions and is stable', () => {
  const classes = rowsOf('sibling_disagreement');
  const asc = sortRows(classes, 'disagreement_share', false).map(
    (r) => r.disagreement_share,
  );
  const desc = sortRows(classes, 'disagreement_share', true).map(
    (r) => r.disagreement_share,
  );
  assert.deepEqual(asc, [0.05, 0.125, null]);
  assert.deepEqual(desc, [0.125, 0.05, null]);
  assert.deepEqual(
    sortRows(classes, 'game', false).map((r) => r.game),
    ['cs2', 'lol', null],
  );
});

test('display formatting never alters the exact copy', () => {
  assert.equal(formatValue(null), '—');
  assert.equal(formatValue(0), '0');
  assert.equal(formatValue(0.125, true), '12.5%');
  assert.equal(formatValue(1234567), '1,234,567');
  assert.equal(formatValue(1.23456), '1.23');
  assert.equal(formatValue(['a', 'b']), 'a, b');
  assert.equal(
    describeCoverage({
      ok: 3,
      lens: [{ lens: 'cross', count: 1 }],
      none: null,
    }),
    'ok 3 · lens (lens cross · count 1) · none null',
  );
});

// ------------------------------------------------------------------ mount

async function request(port: number, method: string, target: string) {
  return new Promise<{ status: number; body: string }>((resolve, reject) => {
    const req = http.request(
      { host: '127.0.0.1', port, method, path: target },
      (reply) => {
        const chunks: Buffer[] = [];
        reply.on('data', (c) => chunks.push(c));
        reply.on('end', () =>
          resolve({
            status: reply.statusCode ?? 0,
            body: Buffer.concat(chunks).toString(),
          }),
        );
      },
    );
    req.on('error', reject);
    req.end();
  });
}

test('RESEARCH_AGGREGATES_DIR is served read-only at /aggregates', async () => {
  const { dir } = fixture();
  const outside = mkdtempSync(path.join(tmpdir(), 'research-aggregates-out-'));
  writeFileSync(path.join(outside, 'secret.json'), '{}');
  symlinkSync(path.join(outside, 'secret.json'), path.join(dir, 'link.json'));
  const mounts = mountsFromEnv({ RESEARCH_AGGREGATES_DIR: dir });
  assert.deepEqual(Object.keys(mounts), ['/aggregates']);
  assert.deepEqual(mountsFromEnv({}), {});
  const server = http.createServer((req, res) => {
    handleMounts(mounts, req, res).then((handled) => {
      if (!handled) {
        res.statusCode = 418;
        res.end();
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const { port } = server.address() as { port: number };
  try {
    const current = await request(port, 'GET', '/aggregates/current.json');
    assert.equal(current.status, 200);
    assert.equal(JSON.parse(current.body).version, VERSION);
    const view = await request(
      port,
      'GET',
      `/aggregates/${VERSION}/views/coverage.json`,
    );
    assert.equal(view.status, 200);
    assert.equal(
      (await request(port, 'HEAD', '/aggregates/current.json')).status,
      200,
    );
    for (const method of ['POST', 'PUT', 'DELETE'])
      assert.equal(
        (await request(port, method, '/aggregates/current.json')).status,
        405,
      );
    assert.equal(
      (await request(port, 'GET', '/aggregates/link.json')).status,
      403,
    );
    assert.equal(
      (await request(port, 'GET', '/aggregates/../etc/passwd')).status,
      403,
    );
    assert.equal(
      (await request(port, 'GET', '/aggregates/missing.json')).status,
      404,
    );
    assert.equal((await request(port, 'GET', '/elsewhere')).status, 418);
  } finally {
    server.close();
    server.closeAllConnections();
    rmSync(dir, { recursive: true });
    rmSync(outside, { recursive: true });
  }
});
