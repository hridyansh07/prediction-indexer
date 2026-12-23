// Plain words for every code the report carries. An unknown code shows as itself,
// so nothing is ever renamed into something it is not.
import type {
  Block,
  Bound,
  Direction,
  Effect,
  Scenario,
  Verdict,
} from './report-format';

const words = (code: string) => {
  const text = code.replaceAll('_', ' ').replaceAll('-', ' ');
  return text.charAt(0).toUpperCase() + text.slice(1);
};
const from =
  (table: Record<string, string>) =>
  (code: string | null | undefined): string =>
    code == null ? '' : (table[code] ?? words(code));

export const VENUES: Record<
  Direction,
  { maker: string; hedge: string; short: string }
> = {
  make_pm: {
    maker: 'Polymarket',
    hedge: 'Kalshi',
    short: 'Post on Polymarket',
  },
  make_k: { maker: 'Kalshi', hedge: 'Polymarket', short: 'Post on Kalshi' },
};
export const venueName = from({ kalshi: 'Kalshi', polymarket: 'Polymarket' });

export const blockName: Record<Block, string> = {
  development: 'Development games',
  held_out: 'Held-out games',
};
export const blockNote: Record<Block, string> = {
  development:
    'Seen while the strategy was built. Good for learning, weak as proof.',
  held_out: 'Kept closed until the rules were frozen. This is the real test.',
};
export const boundName: Record<Bound, string> = {
  P: 'Pessimistic',
  N: 'Neutral',
  O: 'Optimistic',
};
export const scenarioName: Record<Scenario, string> = {
  on: 'Charged',
  off: 'Not charged',
};
export const verdictName: Record<Verdict, string> = {
  go: 'Go',
  no_go: 'No go',
  insufficient: 'Not enough evidence',
};
export const cellName = (cell: string) => `${cell.replace('-', ' / ')} ms`;

export const effectName: Record<Effect, string> = {
  breach: 'Hard limits',
  evidence: 'Evidence',
  timing: 'Hedge timing',
  performance: 'Profit',
};

export const familyName = from({
  moneyline: 'Moneyline',
  spread: 'Spread',
  total: 'Total',
  other: 'Other',
});
export const sportName = from({ ice_hockey: 'Ice hockey' });

export const ruleName = from({
  hard_limits: 'No hard limit was broken',
  paired_within_2s: 'Contracts hedged within 2 seconds',
  unresolved_5s: 'Contracts still open after 5 seconds',
  unresolved_30s: 'Contracts still open after 30 seconds',
  known_exposure: 'Games with unknown exposure',
  complete_execution: 'Contracts with an unknown hedge result',
  complete_attribution: 'Games with hedges we cannot price',
  imputed_share: 'Fills assumed during recording gaps',
  missed_share: 'Possible fills we could not see',
  active_games: 'Games with at least one fill',
  filled_orders: 'Orders that took a fill',
  filled_units: 'Contracts filled',
  eligible_games: 'Games that could be traded',
  settlement_verified: 'Games without a checked settlement',
  maker_fee_evidence: 'Games without dated maker-fee evidence',
  clean_size: 'Contracts free of fill-model warnings',
  print_linkage: 'Trade volume matched to book changes',
  filled_in_linked_markets: 'Contracts filled in well-matched markets',
  neutral_total: 'Total net result',
  neutral_interval: 'Low end of the profit range per game',
  concentration: 'Largest game as a share of the total',
  nonnegative_total: 'Total net result does not lose',
});

export const MONEY_LINES: { key: string; name: string; note: string }[] = [
  {
    key: 'spread',
    name: 'Edge when filled',
    note: 'One dollar, less our price and the best hedge price at the moment of the fill. Below zero means the hedge had already moved away.',
  },
  {
    key: 'adverse',
    name: 'Hedge price moved',
    note: 'How far the best hedge price moved before our hedge arrived.',
  },
  {
    key: 'slippage',
    name: 'Paid past the best price',
    note: 'Extra paid because the best level was too small.',
  },
  {
    key: 'unattributed',
    name: 'Cannot be split',
    note: 'Hedges with no price to compare against. Counted whole.',
  },
  {
    key: 'residual_floor',
    name: 'Contracts left unhedged',
    note: 'Valued at the worst normal result of the game.',
  },
  {
    key: 'maker_fees',
    name: 'Maker fees',
    note: 'Charged on our posted orders.',
  },
  { key: 'hedge_fees', name: 'Hedge fees', note: 'Charged on the hedges.' },
  {
    key: 'exit_fees',
    name: 'Exit fees',
    note: 'Charged when a position was sold back instead of hedged.',
  },
];
export const FEE_KEYS = new Set(['maker_fees', 'hedge_fees', 'exit_fees']);

export const stageName = from({
  primary: 'First hedge',
  retry: 'Second try',
  final: 'Last try',
  flatten: 'Close out',
});
export const stageNote = from({
  primary: 'Sent as soon as the fill is known.',
  retry: 'A tenth of a second after a miss, at a slightly worse limit.',
  final: 'Sell back where we bought, or buy the hedge at a wider limit.',
  flatten: 'After 5 seconds: leave at any price, once a second.',
});

export const ENDINGS: { key: string; name: string; note: string }[] = [
  {
    key: 'on_time',
    name: 'Hedged in time',
    note: 'Paired on the other venue within 2 seconds.',
  },
  {
    key: 'late_paired',
    name: 'Hedged late',
    note: 'Paired, but by a later stage or after 2 seconds.',
  },
  {
    key: 'exited',
    name: 'Sold back',
    note: 'Sold on the venue where it was bought.',
  },
  { key: 'held', name: 'Never hedged', note: 'Held to the end of the game.' },
  {
    key: 'pending',
    name: 'Result unknown',
    note: 'A recording gap hides what happened.',
  },
];

export const statusName = from({
  hedged: 'Hedged in time',
  hedged_late: 'Hedged late',
  exited: 'Sold back',
  mixed: 'Part hedged, part sold',
  held: 'Left unhedged',
  unknown: 'Result unknown',
});

/** Why a quote was not posted or a hedge was not sent or filled. */
export const reasonName = from({
  route: 'No matching market',
  grid: 'Price not allowed by the venue',
  minimum: 'Below the minimum size',
  book: 'Order book missing or crossed',
  stale: 'Prices too old',
  delay: 'Venue delay unknown or too long',
  fee: 'Fee unknown',
  depth: 'Not enough contracts to hedge',
  margin: 'Edge too small after fees',
  occupied: 'Our own order was in the way',
  quantity: 'Position limit reached',
  capital: 'Capital limit reached',
  loss: 'Loss limit reached',
  deadline: 'Out of time',
  partial: 'Filled in part',
  miss: 'Nothing at our limit',
  unknown: 'Result unknown',
  stop: 'Trading already stopped',
  end: 'Game ended',
  ok: 'Filled in full',
});
/** The same checks on a new quote, where `miss` means it crossed the book. */
export const quoteReasonName = (reason: string) =>
  reason === 'miss' ? 'Would have traded at once' : reasonName(reason);
const CANCELLED: Record<string, string> = {
  ok: 'Outbid by someone else',
  margin: 'Edge became too small',
  depth: 'Too few contracts left to hedge',
  stale: 'Prices became too old',
  book: 'Order book missing or crossed',
  partial: 'Filled in part, or a fill elsewhere in the market',
  quantity: 'Position limit reached',
  capital: 'Capital limit reached',
  loss: 'Loss limit reached',
  stop: 'Trading stopped',
  end: 'Game about to end',
  recovery: 'Recording broke off',
};
/** What took a posted order out of the book, other than filling completely. */
export const endingName = (how: string, reason: string) => {
  if (how === 'censored')
    return reason === 'recovery'
      ? 'Unknown: the recording broke off'
      : `Unknown: ${reasonName(reason).toLowerCase()}`;
  if (how === 'rejected')
    return `Refused on arrival: ${quoteReasonName(reason).toLowerCase()}`;
  return CANCELLED[reason] ?? reasonName(reason);
};
/** Why a price after a fill could not be read, following a count. */
export const missingName = from({
  origin: 'without a price at the fill',
  empty: 'with nobody on that side',
  book: 'with the book missing or crossed',
  stale: 'with prices too old',
  route: 'with the market gone',
  end: 'after the end of the game',
});
export const noticeName = (kind: string, reason: string) =>
  kind === 'stop'
    ? reason === 'deadline'
      ? 'Stopped: a fill was still open after 5 seconds'
      : reason === 'loss'
        ? 'Stopped: the loss stop was reached'
        : `Stopped: ${reasonName(reason).toLowerCase()}`
    : `Limit broken: ${from({ loss: 'possible loss', quantity: 'position size', capital: 'capital' })(reason).toLowerCase()}`;

export const excludedName = from({
  alias: 'same bet as a market already used',
  unmatched: 'no match on the other venue',
  family: 'not a moneyline, spread or total',
  books: 'order books do not form a simple pair',
  scope: 'does not cover the full game',
  partition: 'outcomes do not split cleanly',
});

export const flagName = from({
  depth_limit: 'large against the book',
  flow_limit: 'large against recent trading',
  print_limit: 'large against the trade',
  short_history: 'little trading history',
  dust: 'tiny remainder',
  book_cross: 'book crossed our price',
  grid_assumed: 'price step assumed',
  imputed: 'assumed in a gap',
});

export const voidName = from({
  normal: 'Settles normally',
  refund: 'Refunded',
  half: 'Pays half',
});

export const problemName = from({
  ineligible: 'No tradable pair of markets',
  unknown_make_pm: 'Unknown exposure when posting on Polymarket',
  unknown_make_k: 'Unknown exposure when posting on Kalshi',
});

export const minimumName = from({
  eligible_games: 'games',
  active_games: 'games with fills',
  filled_orders: 'filled orders',
  filled_units: 'filled contracts',
});
