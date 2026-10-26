// The probes table model (RESEARCH_EVENT_SHOWCASE_V1 §6.3).
//
// A probe chunk carries the SDK probe rows with their exact derived fields, written by
// the Python build. This module only lays them out for display. The two ratios the
// table shows (fill ratio and net after loss) are exact rational arithmetic on those
// canonical strings (matched ÷ decision sets; value − gross leg loss), never floats.

export interface ProbeRecord {
  sizing: string;
  confirm_ms: number;
  arrival_ms: number;
  sequencing: string;
  status: string;
  decision_sets: string | null;
  matched_sets: string | null;
  value_exact: string | null;
  leg_loss_gross_exact: string | null;
  value_unit: string;
}

export interface ProbeChunkLine {
  id: string;
  probes: ProbeRecord[];
}

export class ProbeChunkError extends Error {}

const decoder = new TextDecoder();

/** A decoded chunk (NDJSON) as episode id to its probe rows. */
export function parseProbeChunk(bytes: Uint8Array): Map<string, ProbeRecord[]> {
  const out = new Map<string, ProbeRecord[]>();
  const text = decoder.decode(bytes);
  for (const line of text.split('\n')) {
    if (line === '') continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      throw new ProbeChunkError('probe chunk has a line that is not JSON');
    }
    const record = parsed as Partial<ProbeChunkLine>;
    if (typeof record.id !== 'string' || !Array.isArray(record.probes))
      throw new ProbeChunkError('probe chunk line has no id or probes');
    if (out.has(record.id))
      throw new ProbeChunkError(`probe chunk repeats episode ${record.id}`);
    out.set(record.id, record.probes);
  }
  return out;
}

// ---------------------------------------------------------------- exact rationals

export interface Rational {
  n: bigint;
  d: bigint;
}

const DECIMAL = /^(-?)(\d+)(?:\.(\d+))?$/;
const FRACTION = /^(-?\d+)\/(\d+)$/;

/** Parse a canonical decimal ("0.0926") or reduced fraction ("61/21340"); anything else throws. */
export function parseExact(text: string): Rational {
  const fraction = FRACTION.exec(text);
  if (fraction) {
    const d = BigInt(fraction[2]);
    if (d === 0n) throw new ProbeChunkError(`zero denominator: ${text}`);
    return { n: BigInt(fraction[1]), d };
  }
  const decimal = DECIMAL.exec(text);
  if (!decimal) throw new ProbeChunkError(`not an exact number: ${text}`);
  const places = (decimal[3] ?? '').length;
  const n = BigInt(decimal[2] + (decimal[3] ?? ''));
  return { n: decimal[1] ? -n : n, d: 10n ** BigInt(places) };
}

const gcd = (a: bigint, b: bigint): bigint => {
  let x = a < 0n ? -a : a;
  let y = b < 0n ? -b : b;
  while (y !== 0n) [x, y] = [y, x % y];
  return x;
};

/**
 * ``n/d`` as a decimal: exact when it terminates, otherwise rounded half away from zero
 * to ``places`` and prefixed with "≈". Trailing zeros are trimmed.
 */
export function formatRational(value: Rational, places: number): string {
  const g = gcd(value.n, value.d) || 1n;
  const n = value.n / g;
  const d = value.d / g;
  const negative = n < 0n;
  const abs = negative ? -n : n;
  let rest = d;
  let twos = 0;
  let fives = 0;
  while (rest % 2n === 0n) [rest, twos] = [rest / 2n, twos + 1];
  while (rest % 5n === 0n) [rest, fives] = [rest / 5n, fives + 1];
  const exact = rest === 1n;
  const scale = exact ? Math.max(twos, fives) : places;
  const factor = 10n ** BigInt(scale);
  let scaled = (abs * factor) / d;
  if (!exact && ((abs * factor) % d) * 2n >= d) scaled += 1n;
  const digits = scaled.toString().padStart(scale + 1, '0');
  const whole = digits.slice(0, digits.length - scale);
  const fraction = digits.slice(digits.length - scale).replace(/0+$/, '');
  const body = fraction ? `${whole}.${fraction}` : whole;
  const zero = scaled === 0n;
  return `${exact ? '' : '≈'}${negative && !zero ? '-' : ''}${body}`;
}

const DASH = '—';

/** A canonical exact string for display: a fraction is approximated, a decimal kept as is. */
export function formatExact(text: string | null, places = 6): string {
  if (text === null) return DASH;
  return text.includes('/') ? formatRational(parseExact(text), places) : text;
}

function difference(a: string | null, b: string | null): Rational | null {
  if (a === null || b === null) return null;
  const x = parseExact(a);
  const y = parseExact(b);
  return { n: x.n * y.d - y.n * x.d, d: x.d * y.d };
}

function quotient(a: string | null, b: string | null): Rational | null {
  if (a === null || b === null) return null;
  const x = parseExact(a);
  const y = parseExact(b);
  if (y.n === 0n) return null;
  const sign = y.n < 0n ? -1n : 1n;
  return { n: x.n * y.d * sign, d: x.d * y.n * sign };
}

// ---------------------------------------------------------------- table rows

export interface ProbeTableRow {
  sizing: string;
  confirmMs: number;
  arrivalMs: number;
  sequencing: string;
  status: string;
  decisionSets: string;
  matchedSets: string;
  /** matched ÷ decision sets. */
  fillRatio: string;
  value: string;
  legLoss: string;
  /** value − gross leg loss. */
  netAfterLoss: string;
  unit: string;
}

export const PROBE_COLUMNS: { key: keyof ProbeTableRow; label: string }[] = [
  { key: 'sizing', label: 'Sizing' },
  { key: 'confirmMs', label: 'Confirm (ms)' },
  { key: 'arrivalMs', label: 'Arrival (ms)' },
  { key: 'sequencing', label: 'Sequencing' },
  { key: 'status', label: 'Status' },
  { key: 'decisionSets', label: 'Decision sets' },
  { key: 'matchedSets', label: 'Matched sets' },
  { key: 'fillRatio', label: 'Fill ratio' },
  { key: 'value', label: 'Value' },
  { key: 'legLoss', label: 'Leg loss' },
  { key: 'netAfterLoss', label: 'Net after loss' },
  { key: 'unit', label: 'Unit' },
];

export function probeRows(probes: ProbeRecord[]): ProbeTableRow[] {
  return probes.map((p) => {
    const ratio = quotient(p.matched_sets, p.decision_sets);
    const net = difference(p.value_exact, p.leg_loss_gross_exact);
    return {
      sizing: p.sizing,
      confirmMs: p.confirm_ms,
      arrivalMs: p.arrival_ms,
      sequencing: p.sequencing,
      status: p.status,
      decisionSets: formatExact(p.decision_sets),
      matchedSets: formatExact(p.matched_sets),
      fillRatio: ratio ? formatRational(ratio, 4) : DASH,
      value: formatExact(p.value_exact),
      legLoss: formatExact(p.leg_loss_gross_exact),
      netAfterLoss: net ? formatRational(net, 6) : DASH,
      unit: p.value_unit,
    };
  });
}

export interface ProbeFilter {
  sizing: string | null;
  sequencing: string | null;
}

export function filterProbeRows(
  rows: ProbeTableRow[],
  filter: ProbeFilter,
): ProbeTableRow[] {
  return rows.filter(
    (row) =>
      (filter.sizing === null || row.sizing === filter.sizing) &&
      (filter.sequencing === null || row.sequencing === filter.sequencing),
  );
}

/** The distinct sizing and sequencing values present, sorted, for the filter controls. */
export function probeFilterOptions(rows: ProbeTableRow[]): {
  sizing: string[];
  sequencing: string[];
} {
  const distinct = (pick: (row: ProbeTableRow) => string) =>
    [...new Set(rows.map(pick))].sort();
  return {
    sizing: distinct((r) => r.sizing),
    sequencing: distinct((r) => r.sequencing),
  };
}
