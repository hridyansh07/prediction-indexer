// A small hand-written aggregates OUT directory (RESEARCH_AGGREGATES_V1 §6):
// current.json, <version>/manifest.json and the six view documents, with correct hashes.
import { createHash } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';

export const VERSION = 'agg-test-v1';
const CONFIG = 'c'.repeat(64);
const POPULATION = {
  version: VERSION,
  events_by_state: { ok: 3 },
  event_date_range: ['2026-09-01', '2026-09-03'],
  statement:
    'Events selected by Targeter v2: at least two venues and at least USD 25,000 known combined moneyline volume. Statistics describe this population, not all markets.',
};

const top = (bundle: string, share: number, exact: string) => ({
  bundle_id: bundle,
  title: `Event ${bundle}`,
  event_date: '2026-09-02',
  market_set: 'ms1',
  disagreement_share: share,
  disagreement_share_exact: exact,
  disagreement_s: 120,
  disagreement_s_exact: '120',
  net_sum: 1.5,
  net_sum_exact: '3/2',
});

const klass = (
  game: string | null,
  types: string,
  pair: string,
  share: number | null,
  review: number,
  relations: string[],
  tops: unknown[],
) => ({
  game,
  market_types: types,
  venue_pair: pair,
  pairs: 4,
  events: 3,
  joint_usable_h: 10.5,
  joint_usable_h_exact: '21/2',
  disagreement_h: 1.25,
  disagreement_h_exact: '5/4',
  disagreement_share: share,
  disagreement_share_exact: share === null ? null : '1/8',
  pair_share_median: 0.1,
  pair_share_p90: 0.2,
  gross_duration_median_s: 4,
  gap_gross_median: 0.03,
  gap_gross_median_exact: '3/100',
  edge_h: 0.5,
  net_selected: 2,
  net_sum: 3.5,
  net_sum_exact: '7/2',
  edge_per_set_median: 1.75,
  edge_per_set_median_exact: '7/4',
  executed_sum: 2.5,
  executed_unknown: 1,
  settlement_review_net: review,
  settlement_review_net_sum: review * 2,
  relations,
  top_pairs: tops,
});

const pairRow = (
  bundle: string,
  game: string,
  types: string,
  pair: string,
  share: number | null,
  lenses: string[],
  relations: string[],
  review = 0,
) => ({
  bundle_id: bundle,
  title: `Event ${bundle}`,
  event_date: '2026-09-02',
  game,
  market_set: 'ms1',
  market_types: types,
  relations,
  venue_pair: pair,
  market_count: 2,
  lenses,
  joint_usable_s: 3600,
  disagreement_s: 120,
  disagreement_share: share,
  disagreement_share_exact: share === null ? null : '1/30',
  net_selected: 1,
  net_sum: 1.5,
  net_sum_exact: '3/2',
  edge_per_set_median: 1.5,
  executed_sum: 1,
  executed_unknown: 0,
  settlement_review_net: review,
  settlement_review_net_sum: review * 2,
  longest_gross_s: 30,
  gap_gross_median: 0.02,
  edge_s: 60,
  gross_episodes: 4,
  gross_unselected: 1,
  net_episodes: 2,
  net_unselected: 1,
});

const edge = (
  kind: string,
  period: string,
  types: string,
  net: number,
  med: number | null,
  perHour: number | null,
) => ({
  period_kind: kind,
  period,
  market_types: types,
  events: net === 0 ? 1 : 2,
  market_hours: 12,
  net_selected: net,
  edge_per_set_median: med,
  edge_per_set_median_exact: med === null ? null : String(med),
  edge_per_set_p90: med,
  executed_sum: net,
  executed_per_market_hour: perHour,
  executed_unknown: 0,
  settlement_review_net_sum: 0,
  net_sum: net * 1.5,
  net_per_market_hour: perHour,
  net_per_market_hour_exact: perHour === null ? null : String(perHour),
  settlement_review_net: 0,
  gross_selected: net,
  disagreement_h: 0.5,
});

const dur = (pair: string, lens: string, kind: string) => ({
  venue_pair: pair,
  lens,
  kind,
  episodes: 9,
  duration_median_s: 2.5,
  duration_p75_s: 6,
  duration_p90_s: 12,
  duration_p99_s: 30,
  duration_max_s: 40,
  share_ge: [
    { threshold_ms: 1000, share_exact: '2/3', share: 0.6667 },
    { threshold_ms: 5000, share_exact: '1/3', share: 0.3333 },
  ],
  censored_share: 0.1,
  pair_hours: 30,
});

export function views(): Record<string, unknown> {
  const doc = (view: string, rows: unknown[], extra: object = {}) => ({
    view,
    view_version: 3,
    config_sha256: CONFIG,
    population: POPULATION,
    notes: [`${view} note`],
    rows,
    ...extra,
  });
  return {
    sibling_disagreement: doc('sibling_disagreement', [
      klass(
        'cs2',
        'series_moneyline',
        'kalshi+polymarket',
        0.125,
        1,
        ['twin'],
        [top('b-alpha', 0.4, '2/5'), top('b-beta', 0.2, '1/5')],
      ),
      klass(
        'lol',
        'map_winner+series_moneyline',
        'kalshi+polymarket',
        0.05,
        0,
        ['sibling'],
        [top('b-gamma', 0.1, '1/10')],
      ),
      klass(
        null,
        'series_moneyline',
        'kalshi+polymarket',
        null,
        0,
        ['twin'],
        [],
      ),
    ]),
    sibling_pairs: doc('sibling_pairs', [
      pairRow(
        'b-alpha',
        'cs2',
        'series_moneyline',
        'kalshi+polymarket',
        0.4,
        ['cross'],
        ['twin'],
        1,
      ),
      pairRow(
        'b-beta',
        'cs2',
        'series_moneyline',
        'kalshi+polymarket',
        0.2,
        ['cross', 'multi'],
        ['twin'],
      ),
      pairRow(
        'b-gamma',
        'lol',
        'map_winner+series_moneyline',
        'kalshi+polymarket',
        0.1,
        ['multi'],
        ['sibling'],
      ),
    ]),
    edge_by_period: doc('edge_by_period', [
      edge('day', '2026-09-01', 'series_moneyline', 2, 1.5, 0.25),
      edge('day', '2026-09-01', 'map_winner+series_moneyline', 1, 0.75, 0.1),
      edge('day', '2026-09-02', 'series_moneyline', 0, null, 0),
      edge('day', '2026-09-02', 'map_winner+series_moneyline', 3, 2, 0.4),
      edge('week', '2026-W36', 'series_moneyline', 2, 1.5, 0.25),
    ]),
    disagreement_duration_by_venue_pair: doc(
      'disagreement_duration_by_venue_pair',
      [
        dur('kalshi+polymarket', 'all', 'gross'),
        dur('kalshi+polymarket', 'all', 'net'),
        dur('kalshi+polymarket', 'cross', 'gross'),
      ],
    ),
    coverage: doc('coverage', [], {
      coverage: {
        excluded_events: {
          counts_by_reason: [{ reason: 'series_voided', count: 1 }],
          events: [
            {
              bundle_id: 'voided',
              title: 'Voided match',
              reason: 'series_voided',
            },
          ],
        },
        settlement_states: [{ venue: 'kalshi', state: 'normal', count: 9 }],
        events_by_series_decided_state: [
          { series_decided_state: 'decided', count: 2 },
          { series_decided_state: 'undecided', count: 1 },
          { series_decided_state: 'profile_unavailable', count: 1 },
        ],
        events_by_state: [
          { state: 'extract_failed', count: 1 },
          { state: 'ok', count: 3 },
        ],
        events_by_context_state: [{ context_state: 'ok', count: 4 }],
        lenses_by_state: [
          { lens: 'cross', state: 'ok', count: 3 },
          { lens: 'multi', state: 'failed', count: 1 },
        ],
        market_sets_by_joint_state: [{ joint_state: 'ok', count: 5 }],
        markets_by_availability_state: [
          { availability_state: 'ok', count: 9 },
          { availability_state: 'missing', count: 1 },
        ],
        episodes_by_kind_ref_status: [
          { kind: 'gross', ref_status: null, count: 10 },
          { kind: 'net', ref_status: 'filled', count: 4 },
        ],
        episodes_by_kind_selection: [
          { kind: 'gross', selected: 6, unselected: 4 },
          { kind: 'net', selected: 3, unselected: 1 },
        ],
      },
    }),
    edge_by_phase: doc('edge_by_phase', [
      {
        lens: 'cross',
        pairing_class: 'series_moneyline',
        phase: 'in_play',
        episodes: 2,
        net_sum: 3,
        net_sum_exact: '3',
        actual_net_sum: 4,
        actual_net_sum_exact: '4',
        settlement_review_actual_net_sum: 0,
        settlement_review_actual_net_sum_exact: '0',
        settlement_review_episodes: 0,
        settlement_review_net_sum: 0,
        settlement_review_net_sum_exact: '0',
        ref_executed_sum: 2.5,
        ref_executed_sum_exact: '2.5',
        median_edge_per_set: 0.03,
        median_edge_per_set_exact: '0.03',
        median_duration_ms: 1500,
        median_duration_ms_exact: '1500',
      },
      {
        lens: 'cover_same',
        pairing_class: 'map_winner+map_handicap',
        phase: 'post_match',
        episodes: 1,
        net_sum: 0,
        net_sum_exact: '0',
        actual_net_sum: 0,
        actual_net_sum_exact: '0',
        settlement_review_actual_net_sum: 9,
        settlement_review_actual_net_sum_exact: '9',
        settlement_review_episodes: 1,
        settlement_review_net_sum: 9,
        settlement_review_net_sum_exact: '9',
        ref_executed_sum: 0,
        ref_executed_sum_exact: '0',
        median_edge_per_set: 0.3,
        median_edge_per_set_exact: '0.3',
        median_duration_ms: 60000,
        median_duration_ms_exact: '60000',
      },
    ]),
    edge_by_settlement: doc(
      'edge_by_settlement',
      [
        {
          lens: 'cross',
          pairing_class: 'series_moneyline',
          phase: 'in_play',
          late: 'before_decided',
          episodes: 2,
          settlement_review_episodes: 0,
          unsettled_episodes: 0,
          net_sum: 3,
          net_sum_exact: '3',
          actual_net_sum: 4,
          actual_net_sum_exact: '4',
          ref_executed_sum: 2.5,
          ref_executed_sum_exact: '2.5',
          median_edge_per_set: 0.03,
          median_edge_per_set_exact: '0.03',
          median_duration_ms: 1500,
          median_duration_ms_exact: '1500',
        },
        {
          lens: 'cover_same',
          pairing_class: 'map_winner+map_handicap',
          phase: 'post_match',
          late: 'late_open',
          episodes: 1,
          settlement_review_episodes: 1,
          unsettled_episodes: 0,
          net_sum: 9,
          net_sum_exact: '9',
          actual_net_sum: 9,
          actual_net_sum_exact: '9',
          ref_executed_sum: 0,
          ref_executed_sum_exact: '0',
          median_edge_per_set: 0.3,
          median_edge_per_set_exact: '0.3',
          median_duration_ms: 60000,
          median_duration_ms_exact: '60000',
        },
      ],
      {
        totals: {
          episodes: 3,
          net_sum: 12,
          net_sum_exact: '12',
          actual_net_sum: 13,
          actual_net_sum_exact: '13',
          ref_executed_sum: 2.5,
          ref_executed_sum_exact: '2.5',
        },
      },
    ),
  };
}

/** Writes the fixture below ``dir``; returns the pointer and manifest it wrote. */
export function writeAggregatesFixture(
  dir: string,
  override: Record<string, unknown> = {},
) {
  const sha = (b: Buffer) => createHash('sha256').update(b).digest('hex');
  const docs = { ...views(), ...override };
  mkdirSync(path.join(dir, VERSION, 'views'), { recursive: true });
  const manifestViews: Record<string, unknown> = {};
  for (const [name, doc] of Object.entries(docs)) {
    const bytes = Buffer.from(JSON.stringify(doc) + '\n');
    writeFileSync(path.join(dir, VERSION, 'views', `${name}.json`), bytes);
    manifestViews[name] = {
      path: `views/${name}.json`,
      sha256: sha(bytes),
      byte_length: bytes.length,
    };
  }
  const manifest = Buffer.from(
    JSON.stringify({
      views: manifestViews,
      inputs: [{ key_prefix: 'results/', bundles: 4 }],
      superseded: {},
      config: { sha256: CONFIG },
    }) + '\n',
  );
  writeFileSync(path.join(dir, VERSION, 'manifest.json'), manifest);
  const pointer = {
    version: VERSION,
    manifest_key: `${VERSION}/manifest.json`,
    manifest_sha256: sha(manifest),
    manifest_byte_length: manifest.length,
  };
  writeFileSync(path.join(dir, 'current.json'), JSON.stringify(pointer) + '\n');
  return pointer;
}
