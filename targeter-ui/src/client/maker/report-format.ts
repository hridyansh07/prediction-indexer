// The closed browser report written by `replay.maker_report` (format version 2).
// Money and sizes arrive as exact decimal strings. This file only checks shapes and
// formats text; it never adds results up or judges them.

export const REPORT_VERSION = 2;

export type Direction = 'make_pm' | 'make_k';
export type Scenario = 'on' | 'off';
export type Bound = 'P' | 'N' | 'O';
export type Block = 'development' | 'held_out';
export type Verdict = 'go' | 'no_go' | 'insufficient';
export type Effect = 'breach' | 'evidence' | 'timing' | 'performance';
export type Family = 'moneyline' | 'spread' | 'total';
export type Decimal = string;

export const DIRECTIONS: Direction[] = ['make_pm', 'make_k'];
export const SCENARIOS: Scenario[] = ['on', 'off'];
export const BOUNDS: Bound[] = ['P', 'N', 'O'];
export const BLOCKS: Block[] = ['development', 'held_out'];
export const CELLS = ['100-100', '250-100', '100-250', '250-250', '500-500'];
export const BASE_CELL = '100-100';
export const FAMILIES: Family[] = ['moneyline', 'spread', 'total'];

type Row = (string | number | boolean | null)[];
export type Named = Record<string, string | number | boolean | null>;

export interface VerdictSummary {
  verdict: Verdict;
  stopped_by: Effect | null;
  failed: Partial<Record<Effect, number>>;
}

export interface GameRef {
  id: string;
  key: string;
  label: string;
  sport: string;
  start: string;
  block: Block;
  eligible: boolean;
  problems: string[];
}

export interface BlockSummary {
  block: Block;
  games_in_block: number;
  games_shown: number;
  games_eligible: number;
  evaluated: boolean;
  verdicts: Record<Direction, VerdictSummary> | null;
  overview: Row[];
}

export interface ReportIndex {
  version: 2;
  kind: 'maker_report_index';
  strategy: string;
  source: {
    kind: 'replay' | 'bench' | 'synthetic';
    label: string;
    note: string;
  };
  protocol_sha256: string;
  thresholds_sha256: string;
  limits: Record<
    | 'order'
    | 'market'
    | 'event'
    | 'loss'
    | 'stop_loss'
    | 'venue_capital'
    | 'block_capital_reference',
    Decimal
  >;
  minimums: Record<string, string | number>;
  overview_columns: string[];
  blocks: BlockSummary[];
  games: GameRef[];
}

export interface Gate {
  rule: string;
  effect: Effect;
  passed: boolean;
  decided: boolean;
  cell: string | null;
  path: Bound | null;
  unit: 'share' | 'size' | 'count' | 'money' | 'games' | 'breaches';
  value: Decimal | null;
  limit: Decimal;
  comparison: 'at_least' | 'at_most' | 'above';
  part: string | null;
  whole: string | null;
  detail: string[] | Record<string, number> | null;
}

export interface Estimate {
  exact: string;
  value: Decimal;
}

export interface Performance {
  cell: string;
  path: Bound;
  gated: boolean;
  total: Decimal | null;
  mean: Estimate | null;
  low: Estimate | null;
  high: Estimate | null;
  concurrent_capital: Record<string, Decimal>;
}

export interface DirectionDecision extends VerdictSummary {
  scenario: Scenario | 'mixed';
  gates: Gate[];
  performance: Performance[];
  leave_one_out: Record<
    'sport' | 'start_hour',
    { left_out: string; total: Decimal | null }[]
  >;
}

export interface Decision {
  kind: 'maker_report_decision';
  block: Block;
  report_sha256: string;
  results_sha256: string;
  evidence_sha256: string | null;
  games: number;
  eligible_games: number;
  ineligible: string[];
  excluded_markets: Record<string, string | number>;
  qualifiers: string[];
  directions: Record<Direction, DirectionDecision>;
}

/** Sizes and money of one summed or single summary, exact decimals. */
export type Figures = Record<string, Decimal | null> & {
  net: Decimal | null;
  conditional: Decimal;
};

export interface StageRow {
  stage: string;
  side: 'buy' | 'sell';
  sent: number;
  refused: number;
  requested: Decimal;
  filled: Decimal;
  fill_rate: Decimal | null;
  results: Record<string, number>;
  refusals: Record<string, number>;
}

export interface HedgeTime {
  resolved: Decimal;
  median_s: Decimal | null;
  p95_s: Decimal | null;
  bins: {
    over_s: Decimal;
    to_s: Decimal | null;
    paired: Decimal;
    exited: Decimal;
  }[];
}

interface Amount {
  total: Decimal;
  average: Decimal | null;
}

/** What fills were worth against the hedge: when posted, lost while waiting, when filled. */
export interface Edge {
  fills: number;
  missing: number;
  contracts: Decimal;
  quoted: Amount;
  waiting: Amount;
  at_fill: Amount;
}

/** Average price move some seconds after a fill. Below zero is always against us. */
export interface MoveRow {
  side: 'maker' | 'hedge';
  after_s: Decimal;
  fills: number;
  orders: number;
  games: number;
  contracts: Decimal;
  total: Decimal;
  average: Decimal | null;
  missing: number;
  missing_reasons: Record<string, number>;
  thin: boolean;
}

export interface QuotingRow {
  orders: number;
  filled_orders: number;
  rested: number;
  rested_s: Decimal;
  per_hour: Decimal | null;
  endings: {
    filled: number;
    cancelled: Record<string, number>;
    rejected: Record<string, number>;
    censored: Record<string, number>;
  };
}

export interface Quoting {
  quoting: Record<Family | 'event', QuotingRow>;
  quote_blocks: Record<string, number>;
  hedge_blocks: Record<string, number>;
}

export interface Notice {
  kind: 'stop' | 'breach';
  at: Decimal;
  reason: string;
  unit: string | null;
  observed: Decimal | null;
  limit: Decimal | null;
  market: string | null;
  lot: number | null;
}

export interface Slice extends Quoting {
  kind: 'maker_report_slice';
  block: Block;
  direction: Direction;
  scenario: Scenario;
  cell: string;
  path: Bound;
  games_shown: number;
  games_counted: number;
  active_games: number;
  thin: string[];
  shares: Record<string, Decimal | null>;
  net_per_game: Decimal | null;
  totals: Record<Family | 'event', Figures>;
  sports: (Figures & { sport: string; games: number; active_games: number })[];
  unhedged: { net: Decimal | null; conditional: Decimal } | null;
  stages: StageRow[];
  hedge_time: HedgeTime;
  edge: Edge;
  moves: MoveRow[];
  risk: {
    peaks: Record<string, { value: Decimal; game: string } | null>;
    voids: {
      kalshi: string;
      polymarket: string;
      total: Decimal;
      change: Decimal;
      worst_game: string;
      worst_change: Decimal;
    }[];
  };
  quality: {
    unknown_games: string[];
    imputed_share: Decimal | null;
    missed_share: Decimal | null;
    flagged_share: Decimal | null;
    prints: Decimal;
    linked: Decimal;
    linked_share: Decimal | null;
    markets_with_prints: number;
    markets_below: {
      game: string;
      market: string;
      linked_share: Decimal | null;
    }[];
  };
  notices: (Notice & { game: string })[];
  columns: string[];
  games: Row[];
}

export interface MarketRow {
  id: string;
  venue: string;
  family: Family;
  native: string;
  outcomes: string[];
  pair: string | null;
  prints: Decimal;
  linked: Decimal;
  linked_share: Decimal | null;
  below: boolean;
}

export interface GameDocument extends GameRef {
  window: { start_ns: string; end_ns: string; seconds: Decimal } | null;
  columns: string[];
  runs: Row[];
  markets: MarketRow[];
  excluded_markets: {
    family: string;
    venue: string;
    reason: string;
    markets: number;
  }[];
}

export interface Attempt {
  row: number;
  id: number;
  stage: string;
  side: 'buy' | 'sell';
  market: string | null;
  of: string | null;
  qty: Decimal;
  limit: Decimal | null;
  sent: Decimal;
  due: Decimal | null;
  hold_s: Decimal | null;
  reason: string;
  lots: number[];
  resolved: Decimal;
  filled: Decimal | null;
  best: Decimal | null;
  outcome: string;
  taken: { price: Decimal; qty: Decimal; fee: Decimal }[];
}

export interface OrderStory {
  number: number;
  family: Family;
  market: string;
  hedge_market: string | null;
  status: 'hedged' | 'hedged_late' | 'exited' | 'mixed' | 'held' | 'unknown';
  bought: string | null;
  opened: Decimal;
  closed: Decimal | null;
  took_s: Decimal | null;
  price: Decimal;
  filled: Decimal;
  paired: Decimal;
  on_time: Decimal;
  late_paired: Decimal;
  exited: Decimal;
  held: Decimal;
  pending: Decimal;
  imputed: Decimal;
  money: Record<string, Decimal>;
  result: Decimal;
  open_cost: Decimal;
  fills: {
    row: number;
    at: Decimal;
    price: Decimal;
    qty: Decimal;
    fee: Decimal;
    mode: string;
    flags: string[];
    hedge_ask: Decimal | null;
    local_bid: Decimal | null;
    quoted_hedge: Decimal;
    rested_s: Decimal | null;
    marks: {
      after_s: Decimal;
      bid: Decimal | null;
      ask: Decimal | null;
      reason: string;
      hedge_bid: Decimal | null;
      hedge_ask: Decimal | null;
      hedge_reason: string;
      maker_move: Decimal | null;
      hedge_move: Decimal | null;
    }[];
  }[];
  attempts: Attempt[];
}

export interface RunPath extends Quoting {
  summary: Figures;
  shares: Record<string, Decimal | null>;
  incomplete: boolean;
  families: Record<Family, Figures>;
  unhedged: { net: Decimal | null; conditional: Decimal } | null;
  notices: Notice[];
  excluded_s: Decimal;
  stages: StageRow[];
  hedge_time: HedgeTime;
  voids: {
    kalshi: string;
    polymarket: string;
    worst: Decimal;
    best: Decimal;
    worst_outcome: string | null;
    change: Decimal;
  }[];
  capital: Record<'kalshi' | 'polymarket', Decimal[]>;
  orders: OrderStory[];
}

export interface RunDocument {
  kind: 'maker_report_run';
  game: string;
  direction: Direction;
  scenario: Scenario;
  cell: string;
  manifest_sha256: string;
  paths: Record<Bound, RunPath>;
}

export class ReportError extends Error {
  constructor(
    message: string,
    readonly reason: 'missing' | 'version' | 'damaged' = 'damaged',
  ) {
    super(message);
  }
}

/** Refuse any file this page was not written for. */
export function parseReport<T>(text: string, kind: string, name: string): T {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new ReportError(`${name} is not a report file.`);
  }
  const head = value as { version?: unknown; kind?: unknown } | null;
  if (typeof head !== 'object' || head === null || Array.isArray(head))
    throw new ReportError(`${name} is not a report file.`);
  if (head.version !== REPORT_VERSION)
    throw new ReportError(
      `${name} uses report version ${String(head.version)}. This page reads version ${REPORT_VERSION}. Export the results again with the matching code.`,
      'version',
    );
  if (head.kind !== `maker_report_${kind}`)
    throw new ReportError(`${name} holds the wrong kind of data.`);
  return value as T;
}

/** Column-packed rows as objects. A short row is damage, not a blank. */
export function unpack(columns: string[], rows: Row[]): Named[] {
  return rows.map((row) => {
    if (row.length !== columns.length)
      throw new ReportError('A packed row does not match its columns.');
    return Object.fromEntries(columns.map((name, i) => [name, row[i]]));
  });
}

// -- text -------------------------------------------------------------------------

const MINUS = '\u2212';
export const plot = (value: Decimal | null | undefined): number =>
  value == null ? 0 : Number(value);
export const isZero = (value: Decimal | null | undefined) =>
  value == null || Number(value) === 0;
export const isNegative = (value: Decimal | null | undefined) =>
  value != null && value.startsWith('-') && !isZero(value);

const grouped = (digits: string) =>
  digits.replace(/\B(?=(\d{3})+(?!\d))/g, ',');

/** Every digit the report holds, padded to `places` so columns line up. */
export function exact(value: Decimal, places = 0): string {
  const negative = value.startsWith('-');
  const [whole, part = ''] = (negative ? value.slice(1) : value).split('.');
  const tail = part.padEnd(places, '0');
  return `${negative ? MINUS : ''}${grouped(whole)}${tail ? `.${tail}` : ''}`;
}

/** Dollars to the cent. Amounts under half a cent say so instead of reading as zero. */
export function money(value: Decimal | null | undefined): string {
  if (value == null) return 'Unknown';
  const amount = Number(value);
  if (amount === 0) return '$0.00';
  const size = Math.abs(amount);
  const sign = amount < 0 ? MINUS : '';
  if (size < 0.005) return `${sign}<$0.01`;
  return `${sign}$${size.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

export const signedMoney = (value: Decimal | null | undefined) =>
  value != null && Number(value) > 0 ? `+${money(value)}` : money(value);

export function share(value: Decimal | null | undefined): string {
  if (value == null) return 'None';
  const percent = Number(value) * 100;
  if (percent > 0 && percent < 0.1) return '<0.1%';
  if (percent < 100 && percent > 99.9) return '>99.9%';
  return `${percent.toLocaleString('en-US', { maximumFractionDigits: 1 })}%`;
}

export const size = (value: Decimal | null | undefined) =>
  value == null
    ? 'Unknown'
    : Number(value).toLocaleString('en-US', { maximumFractionDigits: 2 });

export const count = (value: number | string) =>
  Number(value).toLocaleString('en-US');

/** A count with its noun, such as "1 game" or "2,000 games". */
export const plural = (value: number | string, noun: string) =>
  `${count(value)} ${noun}${Number(value) === 1 ? '' : 's'}`;

/** A contract price in cents. */
export const cents = (value: Decimal | null | undefined) =>
  value == null
    ? 'none'
    : `${Number((Number(value) * 100).toFixed(2)).toString()}¢`;

/** A price change in cents. Changes under half a hundredth say so instead of reading as zero. */
export function signedCents(value: Decimal | null | undefined): string {
  if (value == null) return 'none';
  const change = Number(value) * 100;
  if (change === 0) return '0.00¢';
  const sign = change < 0 ? MINUS : '+';
  const size = Math.abs(change);
  return size < 0.005 ? `${sign}<0.01¢` : `${sign}${size.toFixed(2)}¢`;
}

export const rate = (value: Decimal | null) =>
  value === null ? 'None' : Number(value).toFixed(2);

/** A long stretch of time, such as "19 h 43 min". */
export function duration(value: Decimal): string {
  const minutes = Math.floor(Number(value) / 60);
  if (minutes < 1) return seconds(value);
  return minutes < 60
    ? `${minutes} min`
    : `${count(Math.floor(minutes / 60))} h ${minutes % 60} min`;
}

export function seconds(value: Decimal | null | undefined): string {
  if (value == null) return 'none';
  const s = Number(value);
  if (s > 0 && s < 1) return `${Math.max(1, Math.round(s * 1000))} ms`;
  if (s < 90) return `${Number(s.toFixed(2))} s`;
  return clock(value);
}

/** Time since the recorded window opened. */
export function clock(value: Decimal): string {
  const total = Math.floor(Number(value));
  const pad = (n: number) => String(n).padStart(2, '0');
  const hours = Math.floor(total / 3600);
  const rest = `${pad(Math.floor(total / 60) % 60)}:${pad(total % 60)}`;
  return hours ? `${hours}:${rest}` : rest;
}

export function gateValue(gate: Gate, value: Decimal | null): string {
  if (value == null) return 'Not known';
  switch (gate.unit) {
    case 'share':
      return share(value);
    case 'money':
      return money(value);
    case 'size':
      return `${size(value)} contracts`;
    case 'games':
      return `${count(value)} ${value === '1' ? 'game' : 'games'}`;
    default:
      return count(value);
  }
}

export function gateLimit(gate: Gate): string {
  const limit = gateValue(gate, gate.limit);
  if (gate.comparison === 'above') return `more than ${limit}`;
  if (isZero(gate.limit) && gate.comparison === 'at_most') return 'none';
  return `${gate.comparison === 'at_least' ? 'at least' : 'at most'} ${limit}`;
}

// -- address ----------------------------------------------------------------------

export interface View {
  block: Block;
  scenario: Scenario;
  cell: string;
  path: Bound;
  direction: Direction;
}

const pick = <T extends string>(
  value: string | null,
  options: readonly T[],
  fallback: T,
): T => (options.includes(value as T) ? (value as T) : fallback);

/** The slice named by the address. Unknown values fall back to the study's base case. */
export function readView(params: URLSearchParams, index: ReportIndex): View {
  const filled = index.blocks.find((b) => b.games_shown > 0)?.block;
  return {
    block: pick(params.get('games'), BLOCKS, filled ?? 'development'),
    scenario: pick(params.get('fee'), SCENARIOS, 'on'),
    cell: pick(params.get('speed'), CELLS, BASE_CELL),
    path: pick(params.get('fills'), BOUNDS, 'N'),
    direction: pick(params.get('side'), DIRECTIONS, 'make_pm'),
  };
}

export const VIEW_PARAMS = ['games', 'fee', 'speed', 'fills', 'side'];

/** The view part of an address, so links between pages keep the selection. */
export function viewQuery(params: URLSearchParams): string {
  const kept = new URLSearchParams();
  for (const name of VIEW_PARAMS) {
    const value = params.get(name);
    if (value) kept.set(name, value);
  }
  const text = kept.toString();
  return text ? `?${text}` : '';
}

export const sliceName = (view: View, direction: Direction) =>
  `slices/${view.block}/${direction}.${view.scenario}.${view.cell}.${view.path}.json`;

// -- lists ------------------------------------------------------------------------

export interface GameFilter {
  query: string;
  sport: string;
  /** One market family, or empty for the whole game. */
  family: string;
  show: string;
  sort: string;
  descending: boolean;
}

export const GAME_SHOWS = ['all', 'filled', 'problem', 'losing'] as const;

/** Filter and order the game rows; unknown values always sort last. */
export function selectGames(
  rows: Named[],
  games: Map<string, GameRef>,
  filter: GameFilter,
): { row: Named; game: GameRef }[] {
  const text = filter.query.trim().toLowerCase();
  const end = filter.family ? `_${filter.family}` : '';
  const found = rows.flatMap((row) => {
    const game = games.get(String(row.game));
    if (!game) throw new ReportError('A game row has no entry in the index.');
    const problem =
      !game.eligible || row.incomplete === true || Number(row.breaches) > 0;
    const keep =
      (!text || game.label.toLowerCase().includes(text)) &&
      (!filter.sport || game.sport === filter.sport) &&
      (filter.show === 'all' ||
        (filter.show === 'filled' && Number(row[`filled${end}`]) > 0) ||
        (filter.show === 'problem' && problem) ||
        (filter.show === 'losing' && Number(row[`conditional${end}`]) < 0));
    return keep ? [{ row, game }] : [];
  });
  const key = ({ row, game }: { row: Named; game: GameRef }) => {
    if (filter.sort === 'game') return game.label;
    if (filter.sort === 'start') return game.start;
    const value = row[filter.sort];
    return value == null ? null : Number(value);
  };
  const turn = filter.descending ? -1 : 1;
  return found.sort((a, b) => {
    const [x, y] = [key(a), key(b)];
    if (x === null || y === null)
      return Number(x === null) - Number(y === null);
    if (x === y) return a.game.id < b.game.id ? -1 : 1;
    return (x < y ? -1 : 1) * turn;
  });
}
