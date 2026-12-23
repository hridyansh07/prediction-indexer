import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  mkdtempSync,
  mkdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { reportFile } from '../maker-report-plugin.js';
import { ticks } from '../src/client/maker/charts.js';
import { endingName } from '../src/client/maker/labels.js';
import {
  duration,
  exact,
  gateLimit,
  gateValue,
  money,
  parseReport,
  plural,
  readView,
  REPORT_VERSION,
  ReportError,
  seconds,
  selectGames,
  share,
  signedCents,
  signedMoney,
  sliceName,
  unpack,
  viewQuery,
  type Gate,
  type GameRef,
  type Named,
  type ReportIndex,
  type RunDocument,
  type Slice,
} from '../src/client/maker/report-format.js';

const repo = fileURLToPath(new URL('../../', import.meta.url));

test('reads a report the exporter just wrote', (t) => {
  const root = mkdtempSync(join(tmpdir(), 'maker-report-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const out = join(root, 'report');
  execFileSync(
    join(repo, '.venv/bin/python'),
    [
      '-c',
      'import sys; from replay.maker_report.synthetic import write; write(sys.argv[1], 2, 0, evaluated=False)',
      out,
    ],
    { cwd: repo, env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' } },
  );
  const read = <T>(name: string, kind: string) =>
    parseReport<T>(readFileSync(join(out, name), 'utf8'), kind, name);
  const index = read<ReportIndex>('index.json', 'index');
  assert.equal(index.source.kind, 'synthetic');
  assert.equal(index.blocks[0].verdicts, null);
  const view = readView(new URLSearchParams(), index);
  assert.deepEqual(view, {
    block: 'development',
    scenario: 'on',
    cell: '100-100',
    path: 'N',
    direction: 'make_pm',
  });
  const slice = read<Slice>(sliceName(view, 'make_k'), 'slice');
  const games = new Map(index.games.map((g) => [g.id, g]));
  const rows = unpack(slice.columns, slice.games);
  const shown = selectGames(rows, games, {
    query: '',
    sport: '',
    family: '',
    show: 'all',
    sort: 'conditional',
    descending: true,
  });
  assert.equal(shown.length, 2);
  // Every column the pages ask for exists.
  for (const name of [
    'net',
    'orders_total',
    'filled_spread',
    'net_moneyline',
    'conditional_moneyline',
    'peak_stress',
    'on_time_share',
    'breaches',
    'stops',
  ])
    assert.ok(name in shown[0].row, name);
  const run = read<RunDocument>(
    `games/${shown[0].game.key}/make_k.on.100-100.json`,
    'run',
  );
  assert.equal(run.paths.N.summary.conditional, shown[0].row.conditional);
  assert.equal(run.paths.N.capital.kalshi.length, 120);
  // The observations the Orders page draws.
  assert.deepEqual(
    slice.moves.map((m) => `${m.side} ${m.after_s}`),
    ['maker', 'hedge'].flatMap((s) => ['1', '5', '30'].map((h) => `${s} ${h}`)),
  );
  assert.ok(slice.moves.every((m) => m.thin && m.fills > 0));
  assert.ok(
    Math.abs(
      Number(slice.edge.quoted.total) +
        Number(slice.edge.waiting.total) -
        Number(slice.edge.at_fill.total),
    ) < 1e-9,
  );
  for (const quoting of [slice.quoting, run.paths.N.quoting])
    for (const row of Object.values(quoting)) {
      const { filled, ...others } = row.endings;
      const left = Object.values(others).flatMap((n) => Object.values(n));
      assert.equal(
        left.reduce((sum, n) => sum + n, filled),
        row.orders,
      );
    }
  assert.ok(Object.keys(slice.quote_blocks).length > 0);
  assert.ok(slice.hedge_blocks && !('blocks' in slice));
  const fill = run.paths.N.orders[0].fills[0];
  assert.ok(Number(fill.quoted_hedge) > 0);
  assert.equal(fill.marks.length, 3);
});

test('refuses unknown versions, kinds and damaged files', () => {
  const text = (value: object) => JSON.stringify(value);
  const good = { version: REPORT_VERSION, kind: 'maker_report_index' };
  assert.deepEqual(parseReport(text(good), 'index', 'x'), good);
  assert.throws(
    () => parseReport(text({ ...good, version: 1 }), 'index', 'index.json'),
    (e: ReportError) => e.reason === 'version' && /version 1/.test(e.message),
  );
  assert.throws(() => parseReport(text(good), 'slice', 'x'), /wrong kind/);
  assert.throws(() => parseReport('<html>', 'index', 'x'), /not a report/);
  assert.throws(() => unpack(['a', 'b'], [[1]]), /does not match/);
});

test('shows exact amounts and never rounds a loss to zero', () => {
  assert.equal(exact('-21.62977'), '−21.62977');
  assert.equal(exact('1234.5', 3), '1,234.500');
  assert.equal(money('-0.001'), '−<$0.01');
  assert.equal(money('0'), '$0.00');
  assert.equal(money(null), 'Unknown');
  assert.equal(signedMoney('1.189333'), '+$1.19');
  assert.equal(share('0.0005'), '<0.1%');
  assert.equal(share('0.99995'), '>99.9%');
  assert.equal(share(null), 'None');
  assert.equal(seconds('0.1'), '100 ms');
  assert.equal(seconds('5025'), '1:23:45');
  assert.equal(plural(1, 'game'), '1 game');
});

test('shows price moves with their sign and never as a false zero', () => {
  assert.equal(signedCents('0.038302'), '+3.83¢');
  assert.equal(signedCents('-0.0115'), '−1.15¢');
  assert.equal(signedCents('-0.00003'), '−<0.01¢');
  assert.equal(signedCents('0'), '0.00¢');
  assert.equal(signedCents(null), 'none');
  assert.equal(duration('71011.09'), '19 h 43 min');
  assert.equal(duration('60'), '1 min');
  assert.equal(duration('12.5'), '12.5 s');
});

test('names why an order left the book', () => {
  assert.equal(endingName('cancelled', 'ok'), 'Outbid by someone else');
  assert.equal(endingName('cancelled', 'fee'), 'Fee unknown');
  assert.equal(
    endingName('rejected', 'miss'),
    'Refused on arrival: would have traded at once',
  );
  assert.equal(
    endingName('censored', 'recovery'),
    'Unknown: the recording broke off',
  );
});

test('states gates the way the evaluator compares them', () => {
  const gate = {
    unit: 'share',
    value: '0.776471',
    limit: '0.95',
    comparison: 'at_least',
  } as Gate;
  assert.equal(gateValue(gate, gate.value), '77.6%');
  assert.equal(gateLimit(gate), 'at least 95%');
  const total = { ...gate, unit: 'money', limit: '0', comparison: 'above' };
  assert.equal(gateLimit(total as Gate), 'more than $0.00');
  const open = { ...gate, unit: 'size', limit: '0', comparison: 'at_most' };
  assert.equal(gateLimit(open as Gate), 'none');
  assert.equal(gateValue(gate, null), 'Not known');
});

test('the address holds the view and ignores nonsense', () => {
  const index = {
    blocks: [
      { block: 'development', games_shown: 0 },
      { block: 'held_out', games_shown: 3 },
    ],
  } as ReportIndex;
  const params = new URLSearchParams(
    'fee=off&speed=250-250&fills=Z&side=make_k&q=team',
  );
  assert.deepEqual(readView(params, index), {
    block: 'held_out',
    scenario: 'off',
    cell: '250-250',
    path: 'N',
    direction: 'make_k',
  });
  assert.equal(viewQuery(params), '?fee=off&speed=250-250&fills=Z&side=make_k');
});

test('filters games and keeps unknown results last', () => {
  const game = (id: string, more: Partial<GameRef> = {}): GameRef => ({
    id,
    key: id,
    label: `${id} v Other`,
    sport: 'soccer',
    start: '2026-01-01T00:00:00Z',
    block: 'development',
    eligible: true,
    problems: [],
    ...more,
  });
  const games = new Map(
    [game('a'), game('b'), game('c', { sport: 'basketball' })].map((g) => [
      g.id,
      g,
    ]),
  );
  const row = (id: string, net: string | null, more: Named = {}): Named => ({
    game: id,
    net,
    conditional: net ?? '-1',
    filled: '10',
    incomplete: net === null,
    breaches: 0,
    ...more,
  });
  const rows = [row('a', '9'), row('b', null), row('c', '10')];
  const filter = {
    query: '',
    sport: '',
    family: '',
    show: 'all',
    sort: 'net',
    descending: true,
  };
  const ids = (change: Partial<typeof filter>) =>
    selectGames(rows, games, { ...filter, ...change }).map((x) => x.game.id);
  assert.deepEqual(ids({}), ['c', 'a', 'b']);
  assert.deepEqual(ids({ descending: false }), ['a', 'c', 'b']);
  assert.deepEqual(ids({ show: 'problem' }), ['b']);
  assert.deepEqual(ids({ show: 'losing' }), ['b']);
  // A market choice decides which result is losing.
  rows[0].conditional_total = '-2';
  assert.deepEqual(ids({ show: 'losing', family: 'total' }), ['a']);
  assert.deepEqual(ids({ sport: 'soccer', query: 'A V' }), ['a']);
  assert.throws(() => selectGames([row('x', '1')], games, filter), /no entry/);
});

test('axis steps are round and include zero', () => {
  assert.deepEqual(ticks(-0.4, 0.4, 4), [-0.4, -0.2, 0, 0.2, 0.4]);
  assert.deepEqual(ticks(0, 32, 5), [0, 10, 20, 30]);
});

test('the local server stays inside the report', (t) => {
  const root = mkdtempSync(join(tmpdir(), 'maker-files-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const report = join(root, 'report');
  mkdirSync(join(report, 'games'), { recursive: true });
  writeFileSync(join(report, 'games/a.json'), '{}');
  writeFileSync(join(report, 'notes.txt'), 'no');
  writeFileSync(join(root, 'outside.json'), '{}');
  symlinkSync(join(root, 'outside.json'), join(report, 'link.json'));
  assert.ok(reportFile(report, '/games/a.json?x=1')?.endsWith('/games/a.json'));
  for (const url of [
    '/../outside.json',
    '/%2e%2e/outside.json',
    '/link.json',
    '/notes.txt',
    '/missing.json',
    '/',
    '//etc/passwd.json',
  ])
    assert.equal(reportFile(report, url), null, url);
});
