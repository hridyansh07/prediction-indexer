// Aggregates tab: loading, URL filters and filtering for the view documents of
// RESEARCH_AGGREGATES_V1 §6. The site computes no statistics: rows are displayed,
// filtered and sorted exactly as the documents carry them.
import { verifyIdentity, type Identity } from './research-model';

export type Json = unknown;
/** A view row: statistics are `x` (float, display) beside `x_exact` (string). */
export type Row = Record<string, unknown>;

export const VIEW_NAMES = [
  'sibling_disagreement',
  'sibling_pairs',
  'edge_by_period',
  'disagreement_duration_by_venue_pair',
  'edge_by_phase',
  'edge_by_settlement',
  'coverage',
] as const;
export type ViewName = (typeof VIEW_NAMES)[number];

export interface ViewDocument {
  view: string;
  view_version: number;
  config_sha256: string;
  population: Record<string, unknown>;
  notes: unknown;
  rows: Row[];
  coverage?: Record<string, unknown>;
  totals?: Row;
}

export interface AggregatesPointer {
  version: string;
  manifest_key: string;
  manifest_sha256: string;
  manifest_byte_length: number;
}

export interface AggregatesManifest {
  views: Record<string, { path: string; sha256: string; byte_length: number }>;
  inputs?: unknown;
  superseded?: unknown;
  config?: unknown;
  [key: string]: unknown;
}

export interface Aggregates {
  pointer: AggregatesPointer;
  manifest: AggregatesManifest;
}

/** The aggregates are not mounted (or not a published output): not an integrity failure. */
export class AggregatesUnavailable extends Error {}

export type FetchBytes = (path: string) => Promise<Uint8Array>;

const decoder = new TextDecoder();

export function resolveAggregatesBase(
  configured: string | undefined,
  dev: boolean,
): string {
  return (configured || (dev ? '/aggregates' : '')).replace(/\/+$/, '');
}

/** A fetcher for ``base``; a missing file or a non-file reply is "unavailable". */
export function httpFetcher(
  base: string,
  fetchImpl: typeof fetch = fetch,
): FetchBytes {
  return async (path) => {
    if (!base)
      throw new AggregatesUnavailable(
        'VITE_AGGREGATES_BASE_URL is not configured for this build.',
      );
    const response = await fetchImpl(`${base}/${path}`, {
      credentials: 'omit',
    });
    if (!response.ok)
      throw new AggregatesUnavailable(`${path}: HTTP ${response.status}`);
    return new Uint8Array(await response.arrayBuffer());
  };
}

const isRecord = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);

function parseJson(bytes: Uint8Array, label: string): unknown {
  try {
    return JSON.parse(decoder.decode(bytes));
  } catch {
    throw new AggregatesUnavailable(`${label} is not JSON`);
  }
}

/** current.json (the mutable root), then the manifest checked against the pointer. */
export async function loadAggregates(
  fetchBytes: FetchBytes,
): Promise<Aggregates> {
  const raw = parseJson(
    await fetchBytes(`current.json?t=${Date.now()}`),
    'current.json',
  );
  if (
    !isRecord(raw) ||
    typeof raw.version !== 'string' ||
    typeof raw.manifest_key !== 'string' ||
    typeof raw.manifest_sha256 !== 'string' ||
    typeof raw.manifest_byte_length !== 'number'
  )
    throw new AggregatesUnavailable(
      'current.json is not an aggregates pointer',
    );
  const pointer = raw as unknown as AggregatesPointer;
  if (pointer.manifest_key !== `${pointer.version}/manifest.json`)
    throw new AggregatesUnavailable(
      `current.json: manifest_key ${pointer.manifest_key} is not ${pointer.version}/manifest.json`,
    );
  const bytes = await fetchBytes(pointer.manifest_key);
  await verifyIdentity(
    bytes,
    {
      sha256: pointer.manifest_sha256,
      byte_length: pointer.manifest_byte_length,
    },
    pointer.manifest_key,
  );
  const manifest = parseJson(bytes, pointer.manifest_key);
  if (!isRecord(manifest) || !isRecord(manifest.views))
    throw new AggregatesUnavailable(`${pointer.manifest_key} has no views`);
  return { pointer, manifest: manifest as unknown as AggregatesManifest };
}

/** One view document, verified against the manifest before it is parsed. */
export async function loadView(
  fetchBytes: FetchBytes,
  aggregates: Aggregates,
  name: ViewName,
): Promise<ViewDocument> {
  const entry = aggregates.manifest.views[name];
  if (!entry)
    throw new AggregatesUnavailable(
      `${name} is not in aggregates version ${aggregates.pointer.version}`,
    );
  if (entry.path !== `views/${name}.json`)
    throw new AggregatesUnavailable(`${name}: unexpected path ${entry.path}`);
  const identity: Identity = {
    sha256: entry.sha256,
    byte_length: entry.byte_length,
  };
  const path = `${aggregates.pointer.version}/${entry.path}`;
  const bytes = await fetchBytes(path);
  await verifyIdentity(bytes, identity, path);
  const doc = parseJson(bytes, path);
  if (!isRecord(doc) || doc.view !== name || !Array.isArray(doc.rows))
    throw new AggregatesUnavailable(`${path} is not the ${name} view`);
  if (
    doc.view_version !== 1 &&
    doc.view_version !== 2 &&
    doc.view_version !== 3
  )
    throw new AggregatesUnavailable(
      `${path}: view_version ${String(doc.view_version)} is not supported`,
    );
  return doc as unknown as ViewDocument;
}

// ------------------------------------------------------------------ URL filters

export type PeriodKind = 'day' | 'week';
export type TabName = 'aggregates' | 'events';

export interface AggregateFilters {
  game: string | null;
  types: string[];
  pair: string | null;
  relation: string | null;
  lens: string | null;
  kind: string | null;
  period: PeriodKind;
  review: boolean;
}

export const EMPTY_FILTERS: AggregateFilters = {
  game: null,
  types: [],
  pair: null,
  relation: null,
  lens: null,
  kind: null,
  period: 'day',
  review: false,
};

/** `?tab=events` opens the events list; anything else is the Aggregates tab. */
export function parseTab(params: URLSearchParams): TabName {
  return params.get('tab') === 'events' ? 'events' : 'aggregates';
}

export function withTab(
  params: URLSearchParams,
  tab: TabName,
): URLSearchParams {
  const next = new URLSearchParams(params);
  if (tab === 'events') next.set('tab', 'events');
  else next.delete('tab');
  return next;
}

export function parseAggregateFilters(
  params: URLSearchParams,
): AggregateFilters {
  return {
    game: params.get('ag_game') || null,
    types: (params.get('ag_types') ?? '').split(',').filter((t) => t),
    pair: params.get('ag_pair') || null,
    relation: params.get('ag_rel') || null,
    lens: params.get('ag_lens') || null,
    kind: params.get('ag_kind') || null,
    period: params.get('ag_period') === 'week' ? 'week' : 'day',
    review: params.get('ag_review') === '1',
  };
}

/** ``params`` with the filters written; defaults are removed, unrelated params kept. */
export function withAggregateFilters(
  params: URLSearchParams,
  filters: AggregateFilters,
): URLSearchParams {
  const next = new URLSearchParams(params);
  const put = (key: string, value: string | null) =>
    value ? next.set(key, value) : next.delete(key);
  put('ag_game', filters.game);
  put('ag_types', filters.types.join(',') || null);
  put('ag_pair', filters.pair);
  put('ag_rel', filters.relation);
  put('ag_lens', filters.lens);
  put('ag_kind', filters.kind);
  put('ag_period', filters.period === 'week' ? 'week' : null);
  put('ag_review', filters.review ? '1' : null);
  return next;
}

// ------------------------------------------------------------------ filtering

const asList = (v: unknown): string[] | null =>
  Array.isArray(v) ? v.map(String) : null;

/**
 * Whether ``row`` passes the filters. A filter applies only to rows that carry its
 * field (the views differ), and a null game never matches a game filter.
 */
export function rowMatches(row: Row, f: AggregateFilters): boolean {
  if (f.game !== null && 'game' in row && row.game !== f.game) return false;
  if (f.types.length > 0 && 'market_types' in row) {
    if (!f.types.includes(String(row.market_types))) return false;
  }
  if (f.pair !== null && 'venue_pair' in row && row.venue_pair !== f.pair)
    return false;
  if (f.relation !== null && 'relations' in row) {
    if (!(asList(row.relations) ?? []).includes(f.relation)) return false;
  }
  if (f.lens !== null) {
    if ('lens' in row && row.lens !== f.lens) return false;
    if (!('lens' in row) && 'lenses' in row) {
      if (!(asList(row.lenses) ?? []).includes(f.lens)) return false;
    }
  }
  if (f.kind !== null && 'kind' in row && row.kind !== f.kind) return false;
  if ('period_kind' in row && row.period_kind !== f.period) return false;
  if (f.review && 'settlement_review_net' in row) {
    const n = row.settlement_review_net;
    if (typeof n !== 'number' || n <= 0) return false;
  }
  if (f.review && 'settlement_review_episodes' in row) {
    const n = row.settlement_review_episodes;
    if (typeof n !== 'number' || n <= 0) return false;
  }
  return true;
}

export function filterRows(rows: Row[], f: AggregateFilters): Row[] {
  return rows.filter((row) => rowMatches(row, f));
}

/** Sorted distinct values of a field, or of the members of a list field. */
export function distinct(rows: Row[], key: string): string[] {
  const out = new Set<string>();
  for (const row of rows) {
    const v = row[key];
    if (Array.isArray(v)) v.forEach((x) => out.add(String(x)));
    else if (v !== null && v !== undefined) out.add(String(v));
  }
  return [...out].sort();
}

/** Stable sort by a field; null sorts last whichever way, lists compare by their text. */
export function sortRows(
  rows: Row[],
  key: string,
  desc: boolean,
  get: (row: Row) => unknown = (row) => row[key],
): Row[] {
  const rank = (v: unknown): number | string | null => {
    if (v === null || v === undefined) return null;
    if (typeof v === 'number') return v;
    if (Array.isArray(v)) return v.join(',');
    return String(v);
  };
  return rows
    .map((row, index) => ({ row, index }))
    .sort((a, b) => {
      const x = rank(get(a.row));
      const y = rank(get(b.row));
      if (x === null || y === null)
        return x === y ? a.index - b.index : x === null ? 1 : -1;
      const c =
        typeof x === 'number' && typeof y === 'number'
          ? x - y
          : String(x).localeCompare(String(y));
      return c === 0 ? a.index - b.index : desc ? -c : c;
    })
    .map((e) => e.row);
}

// ------------------------------------------------------------------ display

/** The display copy of a float; `null` is a dash. Shares are percentages. */
export function formatValue(value: unknown, share = false): string {
  if (value === null || value === undefined) return '—';
  if (Array.isArray(value)) return value.map(String).join(', ');
  if (typeof value === 'boolean') return value ? 'yes' : 'no';
  if (typeof value !== 'number') return String(value);
  if (!Number.isFinite(value)) return String(value);
  if (share)
    return `${(value * 100).toLocaleString('en-US', { maximumFractionDigits: 1 })}%`;
  if (Number.isInteger(value)) return value.toLocaleString('en-US');
  const abs = Math.abs(value);
  const digits = abs >= 1000 ? 0 : abs >= 10 ? 1 : abs >= 1 ? 2 : 4;
  return value.toLocaleString('en-US', { maximumFractionDigits: digits });
}

/** The exact string for a tooltip: `<key>_exact` when the row carries it. */
export function exactTitle(row: Row, key: string): string | undefined {
  const exact = row[`${key}_exact`];
  if (typeof exact === 'string') return exact;
  const v = row[key];
  return v === null || v === undefined ? undefined : String(v);
}

/** A coverage value as one line of text: nested objects and lists are flattened. */
export function describeCoverage(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (Array.isArray(value)) return value.map(describeCoverage).join(', ');
  if (isRecord(value))
    return Object.entries(value)
      .map(([k, v]) =>
        isRecord(v) || Array.isArray(v)
          ? `${k} (${describeCoverage(v)})`
          : `${k} ${describeCoverage(v)}`,
      )
      .join(' · ');
  return String(value);
}

/** The population's fixed statement text, when present. */
export function populationStatement(
  population: Record<string, unknown>,
): string | null {
  for (const [key, value] of Object.entries(population))
    if (typeof value === 'string' && /statement|text/.test(key)) return value;
  return null;
}
