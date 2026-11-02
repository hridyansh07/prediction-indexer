// Aggregates tab: readable labels, column definitions with their explanations,
// section copy and the coverage summary. Pure display helpers: nothing here
// computes a statistic, and filters keep using the raw values.
import { exactTitle, formatValue, type Row } from './aggregates-model';

// ------------------------------------------------------------------ labels

const GAMES: Record<string, string> = {
  counter_strike_2: 'Counter-Strike 2',
  league_of_legends: 'League of Legends',
  dota_2: 'Dota 2',
  valorant: 'Valorant',
};

const LENSES: Record<string, string> = {
  cross: 'Cross-venue complete set',
  cover_cross: 'Cross-venue implication cover',
  cover_same: 'Same-venue implication cover',
  multi: 'Same-venue multi-market',
  complement: 'Same-venue complement',
  all: 'All strategies',
};

const KINDS: Record<string, string> = {
  gross: 'Disagreement (before fees)',
  net: 'Edge (after fees)',
};

const upperFirst = (word: string) =>
  word ? word[0].toUpperCase() + word.slice(1) : word;

/** `some_slug` as "Some Slug". */
export function titleCase(slug: string): string {
  return slug
    .split(/[_\s]+/)
    .filter(Boolean)
    .map(upperFirst)
    .join(' ');
}

/** `a_b` as "A b": a sentence-case phrase. */
export function sentenceCase(slug: string): string {
  const text = slug.replace(/_/g, ' ').trim();
  return upperFirst(text);
}

export function gameLabel(game: unknown): string {
  if (game === null || game === undefined) return 'Unknown game';
  const raw = String(game);
  return GAMES[raw] ?? titleCase(raw);
}

export function lensLabel(lens: unknown): string {
  const raw = String(lens);
  return LENSES[raw] ?? titleCase(raw);
}

export function kindLabel(kind: unknown): string {
  const raw = String(kind);
  return KINDS[raw] ?? titleCase(raw);
}

/** `map_handicap+series_moneyline` as "Map handicap + Series moneyline". */
export function marketTypesLabel(types: unknown): string {
  if (types === null || types === undefined) return '—';
  return String(types)
    .split('+')
    .map((t) => sentenceCase(t))
    .join(' + ');
}

/** `kalshi+polymarket` as "Kalshi + Polymarket". */
export function venuePairLabel(pair: unknown): string {
  if (pair === null || pair === undefined) return '—';
  return String(pair)
    .split('+')
    .map((v) => titleCase(v))
    .join(' + ');
}

/** The label for a raw filter value of ``field``. */
export function filterLabel(field: string, raw: string): string {
  switch (field) {
    case 'game':
      return gameLabel(raw);
    case 'types':
      return marketTypesLabel(raw);
    case 'pair':
      return venuePairLabel(raw);
    case 'lens':
      return lensLabel(raw);
    case 'kind':
      return kindLabel(raw);
    case 'relation':
      return sentenceCase(raw.toLowerCase());
    default:
      return raw;
  }
}

// ------------------------------------------------------------------ numbers

/** USD with sensible precision: whole dollars from 1,000, cents from $1, else 4 places. */
export function formatMoney(value: unknown): string {
  if (value === null || value === undefined) return '—';
  if (typeof value !== 'number' || !Number.isFinite(value))
    return String(value);
  if (value === 0) return '$0';
  const abs = Math.abs(value);
  const digits = abs >= 1000 ? 0 : abs >= 1 ? 2 : 4;
  const text = abs.toLocaleString('en-US', {
    minimumFractionDigits: digits === 4 ? 2 : digits,
    maximumFractionDigits: digits,
  });
  return `${value < 0 ? '-' : ''}$${text}`;
}

// ------------------------------------------------------------------ columns

export type CellKind =
  | 'text'
  | 'game'
  | 'types'
  | 'pair'
  | 'lens'
  | 'lenses'
  | 'kind'
  | 'date'
  | 'count'
  | 'number'
  | 'share'
  | 'money';

export interface Column {
  key: string;
  label: string;
  help: string;
  kind: CellKind;
  get?: (row: Row) => unknown;
  title?: (row: Row) => string | undefined;
}

const col = (
  key: string,
  label: string,
  kind: CellKind,
  help: string,
): Column => ({ key, label, kind, help });

export const isTextual = (c: Column) =>
  ['text', 'game', 'types', 'pair', 'lens', 'lenses', 'kind', 'date'].includes(
    c.kind,
  );

export function formatCell(row: Row, c: Column): string {
  const v = c.get ? c.get(row) : row[c.key];
  switch (c.kind) {
    case 'game':
      return v === null || v === undefined ? '—' : gameLabel(v);
    case 'types':
      return marketTypesLabel(v);
    case 'pair':
      return venuePairLabel(v);
    case 'lens':
      return lensLabel(v);
    case 'lenses':
      return Array.isArray(v) && v.length > 0
        ? v.map(lensLabel).join(', ')
        : '—';
    case 'kind':
      return kindLabel(v);
    case 'share':
      return formatValue(v, true);
    case 'money':
      return formatMoney(v);
    default:
      return formatValue(v);
  }
}

/** The tooltip of a cell: the exact string, else the raw value. */
export function cellTitle(row: Row, c: Column): string | undefined {
  if (c.title) return c.title(row);
  return exactTitle(row, c.key);
}

const GAME = col('game', 'Game', 'game', 'The esports title.');
const MARKET_TYPES = col(
  'market_types',
  'Market types',
  'types',
  'The kinds of markets in the related set.',
);
const VENUE_PAIR = col(
  'venue_pair',
  'Venue pair',
  'pair',
  'The venues the set trades on (one venue means siblings on the same exchange).',
);
const SHARE = col(
  'disagreement_share',
  'Disagreement share',
  'share',
  'Of the time every market in the set had a usable quote, the share spent disagreeing.',
);
const GAP = col(
  'gap_gross_median',
  'Gap gross median',
  'money',
  "Typical size of a disagreement: the median of each episode's largest gap, in $ per $1 payout, before fees.",
);
const NET_SELECTED = col(
  'net_selected',
  'Net selected',
  'count',
  'Edges counted once, excluding settlement review.',
);
const NET_SUM = col(
  'net_sum',
  'Net sum',
  'money',
  'Total profit of those edges after fees, at the size the book could fill (USD).',
);
const EDGE_MEDIAN = col(
  'edge_per_set_median',
  'Edge/set median',
  'money',
  'Median profit per contract set after fees.',
);
const EXECUTED_SUM = col(
  'executed_sum',
  'Executed sum',
  'money',
  'Profit that survived a simulated execution with realistic delays (500 ms to confirm, 500 ms to arrive, both legs at once).',
);
const EXECUTED_UNKNOWN = col(
  'executed_unknown',
  'Executed unknown',
  'count',
  'Edges whose execution could not be assessed (book unusable or capture ended).',
);
const REVIEW = col(
  'settlement_review_net',
  'Review episodes',
  'count',
  'Edges flagged for settlement review.',
);
const REVIEW_SUM = col(
  'settlement_review_net_sum',
  'Review net sum',
  'money',
  'Their profit, kept separate because the venues may settle differently.',
);

export const CLASS_COLUMNS: Column[] = [
  GAME,
  MARKET_TYPES,
  VENUE_PAIR,
  col(
    'pairs',
    'Pairs',
    'count',
    'Related market sets in this group, one per event.',
  ),
  col('events', 'Events', 'count', 'Distinct events.'),
  SHARE,
  col(
    'joint_usable_h',
    'Joint usable h',
    'number',
    'Hours every market in the set had a usable quote (the denominator of the share).',
  ),
  col(
    'disagreement_h',
    'Disagreement h',
    'number',
    'Hours spent disagreeing (before fees), overlapping episodes counted once.',
  ),
  GAP,
  col(
    'edge_h',
    'Edge h',
    'number',
    'Hours an edge (after fees) existed, overlapping episodes counted once.',
  ),
  NET_SELECTED,
  NET_SUM,
  EDGE_MEDIAN,
  EXECUTED_SUM,
  EXECUTED_UNKNOWN,
  REVIEW,
  REVIEW_SUM,
];

export const PAIR_COLUMNS: Column[] = [
  col(
    'title',
    'Event',
    'text',
    'The event the market set belongs to; opens the event page.',
  ),
  GAME,
  MARKET_TYPES,
  VENUE_PAIR,
  col('event_date', 'Date', 'date', "The event's date (UTC)."),
  SHARE,
  col(
    'joint_usable_s',
    'Joint usable s',
    'number',
    'Seconds every market in the set had a usable quote (the denominator of the share).',
  ),
  col(
    'disagreement_s',
    'Disagreement s',
    'number',
    'Seconds spent disagreeing (before fees), overlapping episodes counted once.',
  ),
  col(
    'longest_gross_s',
    'Longest gross s',
    'number',
    'The longest single disagreement, in seconds.',
  ),
  GAP,
  col(
    'edge_s',
    'Edge s',
    'number',
    'Seconds an edge (after fees) existed, overlapping episodes counted once.',
  ),
  NET_SELECTED,
  NET_SUM,
  EDGE_MEDIAN,
  EXECUTED_SUM,
  EXECUTED_UNKNOWN,
  REVIEW,
  REVIEW_SUM,
  col(
    'gross_episodes',
    'Gross episodes',
    'count',
    'All disagreement episodes found on the set, before the counted-once rule.',
  ),
  col(
    'gross_unselected',
    'Gross unselected',
    'count',
    'Disagreement episodes removed by the counted-once rule.',
  ),
  col(
    'net_episodes',
    'Net episodes',
    'count',
    'All edge episodes found on the set, before the counted-once rule.',
  ),
  col(
    'net_unselected',
    'Net unselected',
    'count',
    'Edge episodes removed by the counted-once rule.',
  ),
  col(
    'lenses',
    'Lenses',
    'lenses',
    'The strategies that found episodes on the set.',
  ),
];

export const PERIOD_COLUMNS: Column[] = [
  col('period', 'Period', 'date', 'UTC day or ISO week.'),
  MARKET_TYPES,
  col('events', 'Events', 'count', 'Events with markets of these types.'),
  col(
    'market_hours',
    'Market hours',
    'number',
    'Hours those markets had a two-sided quote.',
  ),
  NET_SELECTED,
  EDGE_MEDIAN,
  col(
    'edge_per_set_p90',
    'Edge/set p90',
    'money',
    '90th-percentile profit per set.',
  ),
  NET_SUM,
  col(
    'net_per_market_hour',
    'Net / market h',
    'money',
    'Edge profit per market-hour of quoting.',
  ),
  EXECUTED_SUM,
  col(
    'executed_per_market_hour',
    'Executed / market h',
    'money',
    'Executed profit per market-hour of quoting.',
  ),
  EXECUTED_UNKNOWN,
  REVIEW,
  REVIEW_SUM,
  col(
    'gross_selected',
    'Gross selected',
    'count',
    'Disagreements counted once.',
  ),
  col(
    'disagreement_h',
    'Disagreement h',
    'number',
    'Total disagreement time, in hours.',
  ),
];

/** The share-at-least-a-threshold column of the duration view. */
export function thresholdColumn(thresholdMs: number): Column {
  const text =
    thresholdMs >= 1000 ? `${thresholdMs / 1000} s` : `${thresholdMs} ms`;
  const entry = (r: Row) =>
    ((r.share_ge as Row[] | undefined) ?? []).find(
      (s) => s.threshold_ms === thresholdMs,
    );
  return {
    key: `share_ge_${thresholdMs}`,
    label: `≥ ${text}`,
    kind: 'share',
    help: `Share of episodes that lasted at least ${text}.`,
    get: (r) => entry(r)?.share ?? null,
    title: (r) => {
      const e = entry(r);
      return typeof e?.share_exact === 'string' ? e.share_exact : undefined;
    },
  };
}

export function durationColumns(thresholds: number[]): Column[] {
  return [
    VENUE_PAIR,
    col(
      'lens',
      'Strategy',
      'lens',
      'The strategy (lens) that found the episodes; "All strategies" pools them.',
    ),
    col(
      'kind',
      'Kind',
      'kind',
      'Disagreement (before fees) or Edge (after fees).',
    ),
    col(
      'episodes',
      'Episodes',
      'count',
      'Opportunities, counted once after overlap removal.',
    ),
    col(
      'duration_median_s',
      'Median s',
      'number',
      'Median lifetime, in seconds.',
    ),
    col(
      'duration_p75_s',
      'p75 s',
      'number',
      '75th-percentile lifetime, in seconds.',
    ),
    col(
      'duration_p90_s',
      'p90 s',
      'number',
      '90th-percentile lifetime, in seconds.',
    ),
    col(
      'duration_p99_s',
      'p99 s',
      'number',
      '99th-percentile lifetime, in seconds.',
    ),
    col('duration_max_s', 'Max s', 'number', 'Longest lifetime, in seconds.'),
    ...thresholds.map(thresholdColumn),
    col(
      'censored_share',
      'Censored',
      'share',
      'Share still open when capture ended (their duration is a lower bound).',
    ),
    col(
      'pair_hours',
      'Pair hours',
      'number',
      'Jointly quoted hours of the market sets involved.',
    ),
  ];
}

/** The mini table of an expanded class row. */
export const TOP_PAIR_COLUMNS: Column[] = [
  col(
    'title',
    'Event',
    'text',
    'The event the market set belongs to; opens the event page.',
  ),
  col('event_date', 'Date', 'date', "The event's date (UTC)."),
  col(
    'market_set',
    'Market set',
    'text',
    'The related market set inside the event.',
  ),
  col(
    'disagreement_share',
    'Share',
    'share',
    'Of the time every market in the set had a usable quote, the share spent disagreeing.',
  ),
  col(
    'disagreement_s',
    'Disagreement s',
    'number',
    'Seconds spent disagreeing (before fees), overlapping episodes counted once.',
  ),
  col(
    'net_sum',
    'Net sum',
    'money',
    'Total profit of the set’s edges after fees (USD).',
  ),
];

// ------------------------------------------------------------------ sections

export const PHASE_DEFINITIONS: Record<string, string> = {
  post_match:
    'Starts at or after the series moneyline’s final extreme run began, on any venue.',
  after_leg_decided:
    'At or after a leg market’s decided time, without a reached series decided time.',
  leg_deciding:
    'Before a leg market’s decided time and within the configured deciding window (10 minutes by default), without a reached series decided time.',
  pre_match:
    'Before scheduled start, with none of the higher-priority decided-time conditions.',
  in_play:
    'No decided-time condition applies and the episode is not before a known scheduled start.',
  undetermined: 'The event’s committed profile is unavailable.',
};

export const PHASE_COLUMNS: Column[] = [
  col(
    'lens',
    'Strategy',
    'lens',
    'The lens that recorded the selected net episode.',
  ),
  {
    ...col(
      'pairing_class',
      'Pairing class',
      'text',
      'The recorded semantic class of the episode’s legs.',
    ),
    get: (r) =>
      r.pairing_class == null ? null : sentenceCase(String(r.pairing_class)),
  },
  {
    ...col(
      'phase',
      'Phase',
      'text',
      'Retrospective timing at episode start, using final extreme quote runs; not official settlement.',
    ),
    get: (r) => (r.phase == null ? null : sentenceCase(String(r.phase))),
    title: (r) => PHASE_DEFINITIONS[String(r.phase)],
  },
  col(
    'episodes',
    'Episodes',
    'count',
    'All selected net episodes, including settlement review.',
  ),
  col(
    'net_sum',
    'Net sum',
    'money',
    'Modeled net after fees, summed over unflagged episodes only (USD).',
  ),
  col(
    'settlement_review_episodes',
    'Review episodes',
    'count',
    'Selected net episodes flagged for settlement review, included in Episodes.',
  ),
  col(
    'settlement_review_net_sum',
    'Review net',
    'money',
    'Modeled net of flagged episodes (USD); separate from Net sum.',
  ),
  col(
    'ref_executed_sum',
    'Executed sum',
    'money',
    'Known modeled reference-probe execution, unflagged only (USD); no-trade is zero, unknown is skipped.',
  ),
  col(
    'median_edge_per_set',
    'Median edge / set',
    'money',
    'Median modeled edge per set (USD), including review episodes; null edges are skipped.',
  ),
  col(
    'median_duration_ms',
    'Median ms',
    'number',
    'Median selected-net lifetime in milliseconds, including review; censored durations are lower bounds.',
  ),
  col(
    'actual_net_sum',
    'Actual net',
    'money',
    'Net repriced with real exchange payouts, settled normal unflagged episodes only (USD).',
  ),
  col(
    'settlement_review_actual_net_sum',
    'Review actual net',
    'money',
    'Real-payout net for settled normal review episodes, separate from unflagged actual net (USD).',
  ),
];

export const LATE_DEFINITIONS: Record<string, string> = {
  before_decided:
    'Neither post-match nor after-leg-decided; the late-phase condition has not been reached.',
  late_open:
    'Post-match or after-leg-decided, but before the official end or with no known official end.',
  after_official_end:
    'Post-match or after-leg-decided, starting at or after Kalshi’s series close.',
};

export const SETTLEMENT_COLUMNS: Column[] = [
  ...PHASE_COLUMNS.slice(0, 3),
  {
    ...col(
      'late',
      'Late',
      'text',
      'Late-phase timing relative to the official end, Kalshi’s series close.',
    ),
    get: (r) => sentenceCase(String(r.late)),
    title: (r) => LATE_DEFINITIONS[String(r.late)],
  },
  col(
    'episodes',
    'Episodes',
    'count',
    'All kept selected net episodes, including settlement review.',
  ),
  col(
    'settlement_review_episodes',
    'Review episodes',
    'count',
    'Flagged selected net episodes, included in every sum in this table when settled.',
  ),
  col(
    'net_sum',
    'Paper net',
    'money',
    'Recorded modeled net for all episodes in the row, including review (USD).',
  ),
  col(
    'actual_net_sum',
    'Actual net',
    'money',
    'Net plus (real payout per set minus $1) times quantity; settled normal episodes only, including review (USD).',
  ),
  col(
    'unsettled_episodes',
    'Unsettled',
    'count',
    'Episodes with an unknown leg payout; excluded from actual net, not paper net.',
  ),
  col(
    'ref_executed_sum',
    'Executed sum',
    'money',
    'Known modeled reference execution for all episodes, including review; no-trade is zero, unknown skipped (USD).',
  ),
  ...PHASE_COLUMNS.filter(
    (c) => c.key === 'median_edge_per_set' || c.key === 'median_duration_ms',
  ),
];

export type AggSection =
  | 'classes'
  | 'pairs'
  | 'period'
  | 'duration'
  | 'phase'
  | 'settlement';
export const AGG_SECTIONS: readonly AggSection[] = [
  'classes',
  'pairs',
  'period',
  'duration',
  'phase',
  'settlement',
];

export const SECTION_COPY: Record<
  AggSection,
  { label: string; heading: string; description: string }
> = {
  classes: {
    label: 'Sibling disagreement',
    heading: 'Sibling disagreement (classes)',
    description:
      'Which related markets disagree, and how often. Markets are related when one outcome constrains another: the same outcome on two venues, outcomes that exclude each other, or one that implies another. Two related markets disagree when buying the full set (or cover) on the quoted asks costs less than its $1 payout, before fees. An edge is a disagreement that still pays after fees at the size the book could fill. Each row groups every related market set of one game, market-type combination and venue pair across all events. Expand a row for its most-disagreeing sets, which link to the event.',
  },
  pairs: {
    label: 'Sibling pairs',
    heading: 'Sibling pairs',
    description:
      'Every related market set in every event, ranked by how much of their jointly quoted time they disagreed. Open an event to see the prices and the episodes behind a row.',
  },
  period: {
    label: 'Edge by period',
    heading: 'Edge by period',
    description:
      'How much edge existed per day or per week, split by market type. Market-hours are the hours markets of those types had a two-sided quote, so busier days are comparable to quiet ones. Days with markets but no edge show as zero. Days and weeks are UTC, by the event’s scheduled start.',
  },
  duration: {
    label: 'Disagreement duration',
    heading: 'Disagreement duration by venue pair',
    description:
      'How long disagreements and edges lasted, by venue pair and strategy. Durations are measured on opportunities counted once. Short-lived ones are hard to act on: the share columns show how many lasted at least 1 s, 10 s and 60 s.',
  },
  phase: {
    label: 'Edge by phase',
    heading: 'Edge by phase',
    description:
      'Separate in-play spreads from post-match artifacts. Each row groups selected net episodes by strategy, pairing class and timing at episode start. A book is decided at the start of its final usable extreme-midpoint quote run (default thresholds: at least 0.97 or at most 0.03); a market uses its earliest decided book, and the series uses its earliest decided moneyline market on any venue. This is retrospective quote evidence, not an official match-end time. Review money stays separate; counts and medians include review episodes.',
  },
  settlement: {
    label: 'Edge by settlement',
    heading: 'Edge by settlement',
    description:
      'Reprice selected net episodes with real exchange payouts rather than assuming every set pays $1. Voided matches are excluded, including events with any voided series market or a recorded episode leg on a voided market. The official match end is Kalshi’s series close, never Polymarket’s resolution time. Rows group strategy, pairing class, quote-based phase and late timing; review episodes are included in the paper, actual and modeled execution sums here. Actual net includes only settled normal episodes and is not a claim of executed profit.',
  },
};

export const COUNTED_ONCE_NOTE =
  'Counted once: when several routes overlap in time on the same side of the same book, only the best (most executed, then deepest) is counted; time is the union. Settlement review: opportunities whose venues may resolve the markets differently are kept out of the money columns and shown separately.';

/** `?ag_view=` : unknown values fall back to the default section. */
export function parseAggSection(params: URLSearchParams): AggSection {
  const v = params.get('ag_view');
  return (AGG_SECTIONS as readonly string[]).includes(v ?? '')
    ? (v as AggSection)
    : 'classes';
}

export function withAggSection(
  params: URLSearchParams,
  section: AggSection,
): URLSearchParams {
  const next = new URLSearchParams(params);
  if (section === 'classes') next.delete('ag_view');
  else next.set('ag_view', section);
  return next;
}

// ------------------------------------------------------------------ coverage

export interface CoverageCard {
  key: string;
  label: string;
  value: string;
  sub: string;
  title?: string;
}

const isRecord = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);

const group = (coverage: Record<string, unknown>, key: string): Row[] => {
  const v = coverage[key];
  return Array.isArray(v) ? v.filter(isRecord) : [];
};

const countOf = (r: Row) => (typeof r.count === 'number' ? r.count : 0);
const sum = (rows: Row[]) => rows.reduce((n, r) => n + countOf(r), 0);
const int = (n: number) => n.toLocaleString('en-US');

/** The cards of the "About this data" header, from the coverage document only. */
export function coverageCards(
  coverage: Record<string, unknown>,
  population: Record<string, unknown>,
  version: string,
): CoverageCard[] {
  const cards: CoverageCard[] = [];
  const events = group(coverage, 'events_by_state');
  if (events.length > 0) {
    const ok = sum(events.filter((r) => r.state === 'ok'));
    const total = sum(events);
    const failed = events.filter((r) => r.state !== 'ok' && countOf(r) > 0);
    cards.push({
      key: 'events',
      label: 'Events analysed',
      value: int(ok),
      sub:
        `ok of ${int(total)}` +
        (failed.length
          ? ` · not analysed: ${failed
              .map(
                (r) =>
                  `${int(countOf(r))} ${sentenceCase(String(r.state)).toLowerCase()}`,
              )
              .join(', ')}`
          : ''),
    });
  }
  const selection = group(coverage, 'episodes_by_kind_selection');
  for (const [kind, label] of [
    ['gross', 'Disagreement episodes (before fees)'],
    ['net', 'Edge episodes (after fees)'],
  ] as const) {
    const row = selection.find((r) => r.kind === kind);
    if (!row) continue;
    const selected = Number(row.selected);
    const unselected = Number(row.unselected);
    cards.push({
      key: `episodes_${kind}`,
      label,
      value: int(selected + unselected),
      sub: `counted once after overlap removal: ${int(selected)}`,
      title: `${int(unselected)} removed by the counted-once rule`,
    });
  }
  const sets = group(coverage, 'market_sets_by_joint_state');
  if (sets.length > 0) {
    const okSets = sum(sets.filter((r) => r.joint_state === 'ok'));
    cards.push({
      key: 'sets',
      label: 'Related market sets',
      value: int(sum(sets)),
      sub:
        okSets === sum(sets)
          ? 'all with a usable joint quote'
          : `${int(okSets)} with a usable joint quote`,
    });
  }
  const markets = group(coverage, 'markets_by_availability_state');
  if (markets.length > 0) {
    const okMarkets = sum(markets.filter((r) => r.availability_state === 'ok'));
    cards.push({
      key: 'markets',
      label: 'Markets',
      value: int(sum(markets)),
      sub:
        okMarkets === sum(markets)
          ? 'all with quotes available'
          : `${int(okMarkets)} with quotes available`,
    });
  }
  const range = population.event_date_range;
  cards.push({
    key: 'version',
    label: 'Data version',
    value: version,
    sub:
      isRecord(range) && range.first && range.last
        ? `events ${String(range.first)} to ${String(range.last)}`
        : '',
  });
  return cards;
}

export const COVERAGE_GROUP_TITLES: Record<string, string> = {
  events_by_state: 'Events by state',
  events_by_series_decided_state: 'Events by series decided state',
  events_by_context_state: 'Events by context state',
  events_by_period_basis: 'Events by period basis',
  lenses_by_state: 'Strategies by state',
  books_by_profile_state: 'Order books by profile state',
  markets_by_availability_state: 'Markets by availability',
  market_sets_by_joint_state: 'Market sets by joint-quote state',
  episodes_by_kind_ref_status: 'Episodes by kind and execution status',
  episodes_by_kind_selection: 'Episodes counted once vs removed',
  relations_by_state: 'Relations by state',
  superseded_by_state: 'Superseded inputs by state',
};

export interface CoverageTable {
  key: string;
  title: string;
  columns: string[];
  rows: string[][];
}

function coverageValue(field: string, v: unknown): string {
  if (v === null || v === undefined) return 'none';
  if (field === 'lens') return lensLabel(v);
  if (field === 'kind') return kindLabel(v);
  if (typeof v === 'number') return int(v);
  return sentenceCase(String(v));
}

/** Each coverage group as a small table: its keys, then the counts. Counts sit last. */
export function coverageTables(
  coverage: Record<string, unknown>,
): CoverageTable[] {
  const out: CoverageTable[] = [];
  for (const [key, value] of Object.entries(coverage)) {
    if (!Array.isArray(value) || !value.every(isRecord)) continue;
    const rows = value as Row[];
    const fields: string[] = [];
    for (const r of rows)
      for (const f of Object.keys(r)) if (!fields.includes(f)) fields.push(f);
    const ordered = [
      ...fields.filter(
        (f) => f !== 'count' && f !== 'selected' && f !== 'unselected',
      ),
      ...fields.filter((f) => f === 'selected' || f === 'unselected'),
      ...fields.filter((f) => f === 'count'),
    ];
    out.push({
      key,
      title: COVERAGE_GROUP_TITLES[key] ?? sentenceCase(key),
      columns: ordered.map((f) =>
        f === 'count'
          ? 'Count'
          : f === 'ref_status'
            ? 'Execution status'
            : sentenceCase(f),
      ),
      rows: rows.map((r) => ordered.map((f) => coverageValue(f, r[f]))),
    });
  }
  return out;
}
