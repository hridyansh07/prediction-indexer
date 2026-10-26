import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  corpusStrip,
  IdentityError,
  PackVersionError,
  parseCorpusFilters,
  parsePackManifest,
  planTiles,
  verifyLogical,
  withCorpusFilters,
  type CorpusManifest,
  type LogicalIdentity,
} from '../src/client/research/research-model.js';
import {
  filterProbeRows,
  formatRational,
  parseExact,
  parseProbeChunk,
  probeFilterOptions,
  probeRows,
  ProbeChunkError,
  type ProbeRecord,
} from '../src/client/research/research-probes.js';
import {
  loadSeries,
  SeriesLoadError,
  type SeriesHandle,
  type SeriesInput,
} from '../src/client/research/research-series-core.js';
import {
  SeriesClient,
  SeriesClientError,
  type WorkerLike,
  type WorkerRequest,
} from '../src/client/research/research-series-client.js';

const sha = (bytes: Uint8Array) =>
  createHash('sha256').update(bytes).digest('hex');
const encode = (text: string) => new TextEncoder().encode(text);

// ------------------------------------------------------------------ URL filters

const LENSES = ['complement', 'cross', 'multi'];

test('corpus filters round-trip through the URL', () => {
  const params = new URLSearchParams('lens=cross&game=dota_2&state=ok');
  const filters = parseCorpusFilters(params, LENSES);
  assert.deepEqual(filters, {
    lens: 'cross',
    game: 'dota_2',
    state: 'ok',
    query: '',
  });
  const written = withCorpusFilters(new URLSearchParams(), filters);
  assert.equal(written.toString(), 'lens=cross&game=dota_2&state=ok');
  assert.deepEqual(parseCorpusFilters(written, LENSES), filters);

  const full = {
    lens: 'multi',
    game: 'cs2',
    state: 'failed',
    query: 'Cloud 9',
  } as const;
  const again = parseCorpusFilters(
    new URLSearchParams(withCorpusFilters(new URLSearchParams(), full)),
    LENSES,
  );
  assert.deepEqual(again, full);
});

test('corpus filters: defaults are dropped, unknown values ignored, other params kept', () => {
  assert.deepEqual(
    parseCorpusFilters(new URLSearchParams('lens=nope&state=bogus'), LENSES),
    { lens: 'cross', game: null, state: null, query: '' },
  );
  assert.equal(parseCorpusFilters(new URLSearchParams(), ['a', 'b']).lens, 'a');
  const next = withCorpusFilters(new URLSearchParams('x=1&game=old&state=ok'), {
    lens: 'cross',
    game: null,
    state: null,
    query: '',
  });
  assert.equal(next.get('game'), null);
  assert.equal(next.get('state'), null);
  assert.equal(next.get('x'), '1');
});

test('corpus strip: version, inputs, events by state, events with a page, superseded by state', () => {
  const manifest = {
    version: 'v1',
    inputs: [{ key_prefix: 'abc', corpus_key: null, bundles: 3 }],
    superseded: [
      { state: 'superseded_failed' },
      { state: 'superseded_uncommitted' },
      { state: 'superseded_failed' },
      // A commit superseded by a later commit carries no state (inputs.discover).
      {},
    ],
  } as unknown as CorpusManifest;
  const strip = corpusStrip(manifest, [
    { state: 'ok', pack: 'ok' },
    { state: 'ok', pack: 'ok' },
    { state: 'uncommitted', pack: null },
  ]);
  assert.deepEqual(strip, {
    version: 'v1',
    inputs: [{ keyPrefix: 'abc', bundles: 3 }],
    events: 3,
    eventsByState: [
      ['ok', 2],
      ['uncommitted', 1],
    ],
    withPage: 2,
    supersededByState: [
      ['superseded', 1],
      ['superseded_failed', 2],
      ['superseded_uncommitted', 1],
    ],
  });
});

// ------------------------------------------------------------------ probes table

const probe = (over: Partial<ProbeRecord>): ProbeRecord => ({
  sizing: 'edge',
  confirm_ms: 500,
  arrival_ms: 100,
  sequencing: 'simultaneous',
  status: 'filled',
  decision_sets: '43.48',
  matched_sets: '21.74',
  value_exact: '0.5',
  leg_loss_gross_exact: '0.1250',
  value_unit: 'USD',
  ...over,
});

const CHUNK = [
  {
    id: 'ep1',
    probes: [
      probe({}),
      probe({
        sizing: 't10',
        sequencing: 'slow_first',
        status: 'empty',
        matched_sets: '0',
        value_exact: '0',
        leg_loss_gross_exact: '0.8696',
      }),
      probe({
        status: 'not_confirmed',
        decision_sets: null,
        matched_sets: null,
        value_exact: null,
        leg_loss_gross_exact: null,
      }),
      probe({
        decision_sets: '3',
        matched_sets: '1',
        value_exact: '61/21340',
        leg_loss_gross_exact: '1/3',
      }),
    ],
  },
  { id: 'ep2', probes: [] },
]
  .map((line) => JSON.stringify(line))
  .join('\n')
  .concat('\n');

test('probes table: column values come from the exact fields', () => {
  const chunk = parseProbeChunk(encode(CHUNK));
  assert.deepEqual([...chunk.keys()], ['ep1', 'ep2']);
  const rows = probeRows(chunk.get('ep1')!);
  assert.deepEqual(rows[0], {
    sizing: 'edge',
    confirmMs: 500,
    arrivalMs: 100,
    sequencing: 'simultaneous',
    status: 'filled',
    decisionSets: '43.48',
    matchedSets: '21.74',
    fillRatio: '0.5',
    value: '0.5',
    legLoss: '0.1250',
    netAfterLoss: '0.375',
    unit: 'USD',
  });
  // Value 0 less a loss is a negative net; a zero match is a zero fill ratio.
  assert.equal(rows[1].netAfterLoss, '-0.8696');
  assert.equal(rows[1].fillRatio, '0');
  // Missing stays a dash, never zero.
  assert.equal(rows[2].decisionSets, '—');
  assert.equal(rows[2].fillRatio, '—');
  assert.equal(rows[2].netAfterLoss, '—');
  // Non-terminating exact values are shown approximated, rounded half away from zero.
  assert.equal(rows[3].fillRatio, '≈0.3333');
  assert.equal(rows[3].value, '≈0.002858');
  assert.equal(rows[3].netAfterLoss, '≈-0.330475');
});

test('probes table: sizing and sequencing filters', () => {
  const rows = probeRows(parseProbeChunk(encode(CHUNK)).get('ep1')!);
  assert.deepEqual(probeFilterOptions(rows), {
    sizing: ['edge', 't10'],
    sequencing: ['simultaneous', 'slow_first'],
  });
  assert.equal(
    filterProbeRows(rows, { sizing: null, sequencing: null }).length,
    4,
  );
  assert.equal(
    filterProbeRows(rows, { sizing: 't10', sequencing: null }).length,
    1,
  );
  assert.equal(
    filterProbeRows(rows, { sizing: 'edge', sequencing: 'simultaneous' })
      .length,
    3,
  );
  assert.equal(
    filterProbeRows(rows, { sizing: 't10', sequencing: 'simultaneous' }).length,
    0,
  );
});

test('probe chunk: malformed input is an error, not an empty table', () => {
  assert.throws(() => parseProbeChunk(encode('not json\n')), ProbeChunkError);
  assert.throws(() => parseProbeChunk(encode('{"id":"a"}\n')), ProbeChunkError);
  assert.throws(
    () =>
      parseProbeChunk(
        encode('{"id":"a","probes":[]}\n{"id":"a","probes":[]}\n'),
      ),
    ProbeChunkError,
  );
  assert.throws(() => parseExact('1e5'), ProbeChunkError);
  assert.throws(() => parseExact('1/0'), ProbeChunkError);
  assert.equal(formatRational({ n: 1n, d: 8n }, 2), '0.125');
  assert.equal(formatRational({ n: -2n, d: 3n }, 3), '≈-0.667');
});

// ------------------------------------------------------------------ logical identity

const body = encode('{"a":1}\n{"b":2}\n');
const logical: LogicalIdentity = {
  sha256: sha(body),
  byte_length: body.length,
  records: 2,
};

test('logical identity: matching bytes verify', async () => {
  await verifyLogical(body, logical, 'chunk');
});

test('logical identity: a mismatch is an error naming the file', async () => {
  const tampered = encode('{"a":1}\n{"b":3}\n');
  await assert.rejects(
    verifyLogical(tampered, logical, 'probes/cross/0.ndjson.zst'),
    (error: Error) =>
      error instanceof IdentityError &&
      error.message.includes('probes/cross/0.ndjson.zst') &&
      error.message.includes('SHA-256'),
  );
  await assert.rejects(
    verifyLogical(encode('{"a":1}\n'), logical, 'f'),
    (error: Error) =>
      error instanceof IdentityError && /bytes/.test(error.message),
  );
  // Right length and hash, wrong record count in the manifest.
  await assert.rejects(
    verifyLogical(body, { ...logical, records: 3 }, 'f'),
    (error: Error) =>
      error instanceof IdentityError && /records/.test(error.message),
  );
  // Bytes the browser failed to decode (still a zstd frame) cannot match.
  await assert.rejects(
    verifyLogical(
      Uint8Array.from([0x28, 0xb5, 0x2f, 0xfd, 1, 2, 3]),
      logical,
      'f',
    ),
    IdentityError,
  );
});

test('pack manifest: only pack_version 2 with the new fields is read', () => {
  const id = { sha256: 'a'.repeat(64), byte_length: 1 };
  const file = { logical: { ...id, records: 1 }, stored: id };
  const ok = {
    pack_version: 2,
    transitions: { path: 'k/b/transitions.ndjson.zst', ...file },
    series_config: { max_buckets: 2048, tile_minutes: 10 },
    files: { 'game.json.zst': file },
  };
  assert.equal(parsePackManifest(ok).pack_version, 2);
  assert.throws(
    () => parsePackManifest({ ...ok, pack_version: 1 }),
    PackVersionError,
  );
  assert.throws(
    () => parsePackManifest({ ...ok, files: { 'game.json': id } }),
    PackVersionError,
  );
  assert.throws(
    () => parsePackManifest({ ...ok, transitions: undefined }),
    PackVersionError,
  );
  assert.throws(
    () => parsePackManifest({ ...ok, series_config: { max_buckets: 1 } }),
    PackVersionError,
  );
});

// ------------------------------------------------------------------ worker loader

const INPUT: SeriesInput = {
  books: [{}],
  scopes: [{ start_ns: '0', end_ns: '1' }],
  series_config: { max_buckets: 2048, tile_minutes: 10 },
  identity: logical,
};

function streamOf(...chunks: (Uint8Array | Error)[]) {
  let index = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      const next = chunks[index++];
      if (next === undefined) controller.close();
      else if (next instanceof Error) controller.error(next);
      else controller.enqueue(next);
    },
  });
}

function fakeModule(
  options: { finishError?: string; pushError?: string } = {},
) {
  const log = {
    config: '',
    pushed: [] as number[],
    freed: 0,
    tiles: [] as string[],
  };
  const create = (config: string): SeriesHandle => {
    log.config = config;
    return {
      push(chunk) {
        if (options.pushError) throw new Error(options.pushError);
        log.pushed.push(chunk.length);
      },
      finish() {
        if (options.finishError) throw new Error(options.finishError);
        return encode('{"overview_version":1,"buckets":3,"books":[]}\n');
      },
      tiles: () => Uint32Array.from([0, 10, 20]),
      tile(kind, minute) {
        log.tiles.push(`${kind}:${minute}`);
        return encode(`{"tile_version":1,"minute":${minute}}\n`);
      },
      free() {
        log.freed += 1;
      },
    };
  };
  return { create, log };
}

test('loader: streams every chunk through the module, then returns the overview and tiles', async () => {
  const { create, log } = fakeModule();
  const loaded = await loadSeries(
    create,
    INPUT,
    streamOf(encode('abc'), new Uint8Array(0), encode('defg')),
  );
  assert.deepEqual(log.pushed, [3, 4]);
  assert.deepEqual(JSON.parse(log.config), JSON.parse(JSON.stringify(INPUT)));
  assert.equal((loaded.overview as unknown as { buckets: number }).buckets, 3);
  assert.deepEqual(loaded.tiles, [0, 10, 20]);
  assert.deepEqual(loaded.session.tile('raw', 10), {
    tile_version: 1,
    minute: 10,
  });
  assert.deepEqual(log.tiles, ['raw:10']);
  loaded.session.dispose();
  assert.equal(log.freed, 1);
  assert.throws(() => loaded.session.tile('1s', 0), SeriesLoadError);
});

test('loader: an identity or validation failure rejects and draws nothing', async () => {
  const { create, log } = fakeModule({
    finishError: 'transitions identity mismatch: sha256 differs',
  });
  await assert.rejects(
    loadSeries(create, INPUT, streamOf(encode('abc'))),
    (error: Error) =>
      error instanceof SeriesLoadError &&
      /identity mismatch/.test(error.message),
  );
  assert.equal(log.freed, 1);
});

test('loader: a push failure, and a failed stream, reject and release the module', async () => {
  const pushed = fakeModule({
    pushError: 'row 3: transitions rows are not in time order',
  });
  await assert.rejects(
    loadSeries(pushed.create, INPUT, streamOf(encode('x'))),
    /not in time order/,
  );
  assert.equal(pushed.log.freed, 1);
  const broken = fakeModule();
  await assert.rejects(
    loadSeries(
      broken.create,
      INPUT,
      streamOf(encode('x'), new Error('network reset')),
    ),
    /network reset/,
  );
  assert.equal(broken.log.freed, 1);
  const refused = fakeModule();
  await assert.rejects(
    loadSeries(
      () => {
        throw new Error('config is not JSON');
      },
      INPUT,
      streamOf(),
    ),
    SeriesLoadError,
  );
  assert.equal(refused.log.freed, 0);
});

test('tier choice: overview above 2 h, 1 s tiles to 10 min, raw tiles at or below', () => {
  const built = [0, 10, 20, 30, 40];
  assert.deepEqual(planTiles([0, 3 * 3600], 10, built), {
    tier: 'overview',
    kind: null,
    names: [],
  });
  // 30 min starting at minute 12 touches tiles 10, 20 and 30.
  assert.deepEqual(planTiles([12 * 60, 42 * 60], 10, built), {
    tier: '1s',
    kind: '1s',
    names: ['10', '20', '30', '40'],
  });
  assert.deepEqual(planTiles([12 * 60, 12 * 60 + 600], 10, built), {
    tier: 'raw',
    kind: 'raw',
    names: ['10', '20'],
  });
  // Only tiles the module built are requested: a scope gap has none.
  assert.deepEqual(planTiles([10 * 60, 20 * 60], 10, [0, 20]).names, []);
});

test('worker client: replies resolve by request id; a worker error fails the call', async () => {
  const sent: WorkerRequest[] = [];
  const worker: WorkerLike = {
    postMessage: (message) => sent.push(message),
    terminate: () => sent.push({ id: -1, op: 'tile', kind: '1s', minute: -1 }),
    onmessage: null,
    onerror: null,
  };
  const client = new SeriesClient(worker);
  const opening = client.open('/results/x.zst', INPUT);
  assert.equal(sent[0].op, 'open');
  worker.onmessage!({
    data: {
      id: sent[0].id,
      ok: true,
      op: 'open',
      overview: { buckets: 1 } as never,
      tiles: [0],
    },
  });
  assert.deepEqual((await opening).tiles, [0]);

  const failing = client.tile('raw', 0);
  worker.onmessage!({
    data: { id: sent[1].id, ok: false, error: 'tile raw 0: no such tile' },
  });
  await assert.rejects(failing, /no such tile/);

  const pending = client.tile('1s', 10);
  worker.onerror!({ message: 'worker crashed' });
  await assert.rejects(pending, SeriesClientError);
  client.dispose();
  await assert.rejects(client.tile('1s', 0), /closed/);
});
