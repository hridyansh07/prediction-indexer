import { Fragment, useMemo, useState, type ReactNode } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { AggregatesChart } from './aggregates-chart';
import { useAggregates, useView } from './aggregates-data';
import {
  AggregatesUnavailable,
  describeCoverage,
  distinct,
  EMPTY_FILTERS,
  exactTitle,
  filterRows,
  formatValue,
  parseAggregateFilters,
  populationStatement,
  sortRows,
  withAggregateFilters,
  type AggregateFilters,
  type Aggregates,
  type Row,
  type ViewDocument,
} from './aggregates-model';

interface Column {
  key: string;
  label: string;
  share?: boolean;
  get?: (row: Row) => unknown;
  title?: (row: Row) => string | undefined;
  mono?: boolean;
}

const val = (row: Row, c: Column) => (c.get ? c.get(row) : row[c.key]);

function ViewError(props: { error: Error }) {
  return (
    <div className="error-state" role="alert">
      {props.error.message}
    </div>
  );
}

function Notes(props: { doc: ViewDocument }) {
  const { notes } = props.doc;
  const lines = Array.isArray(notes)
    ? notes.map(String)
    : notes
      ? [String(notes)]
      : [];
  if (lines.length === 0) return null;
  return (
    <p className="muted small agg-notes">
      {lines.map((line, i) => (
        <span key={i} className="reason">
          {line}
        </span>
      ))}
    </p>
  );
}

/** A dense sortable table; the first `limit` rows are drawn, more on request. */
function DataTable(props: {
  label: string;
  columns: Column[];
  rows: Row[];
  rowKey: (row: Row) => string;
  initialSort?: { key: string; desc: boolean };
  expandable?: (row: Row) => ReactNode;
  first?: (row: Row) => ReactNode;
  firstLabel?: string;
  limit?: number;
}) {
  const { columns, rows, expandable, first } = props;
  const [sort, setSort] = useState(props.initialSort ?? null);
  const [open, setOpen] = useState<string | null>(null);
  const [shown, setShown] = useState(props.limit ?? Infinity);
  const sorted = useMemo(() => {
    if (!sort) return rows;
    const column = columns.find((c) => c.key === sort.key);
    return sortRows(
      rows,
      sort.key,
      sort.desc,
      column?.get ? (row) => column.get!(row) : undefined,
    );
  }, [rows, sort, columns]);
  const grid = {
    gridTemplateColumns: `${expandable || first ? 'minmax(150px, 2fr) ' : ''}${columns
      .map(() => 'minmax(84px, 1fr)')
      .join(' ')}`,
    minWidth: `${(expandable || first ? 180 : 0) + columns.length * 94}px`,
  };
  const visible = sorted.slice(0, shown);
  return (
    <div className="research-table-wrap">
      <div
        className="research-table agg-table"
        role="table"
        aria-label={props.label}
      >
        <div className="row head" role="row" style={grid}>
          {(expandable || first) && <span>{props.firstLabel ?? 'Game'}</span>}
          {columns.map((c) => (
            <span key={c.key}>
              <button
                type="button"
                className="sort"
                onClick={() =>
                  setSort((s) => ({
                    key: c.key,
                    desc: s?.key === c.key ? !s.desc : true,
                  }))
                }
              >
                {c.label}
                {sort?.key === c.key ? (sort.desc ? ' ↓' : ' ↑') : ''}
              </button>
            </span>
          ))}
        </div>
        {visible.map((row) => {
          const key = props.rowKey(row);
          const isOpen = open === key;
          return (
            <Fragment key={key}>
              <div
                className={`row${expandable ? ' link' : ''}`}
                role="row"
                style={grid}
                onClick={
                  expandable ? () => setOpen(isOpen ? null : key) : undefined
                }
              >
                {(expandable || first) && (
                  <span>
                    {expandable && (
                      <button
                        type="button"
                        className="sort"
                        aria-expanded={isOpen}
                        aria-label={isOpen ? 'Collapse class' : 'Expand class'}
                        onClick={(e) => {
                          e.stopPropagation();
                          setOpen(isOpen ? null : key);
                        }}
                      >
                        {isOpen ? '▾' : '▸'}{' '}
                      </button>
                    )}
                    {first?.(row)}
                  </span>
                )}
                {columns.map((c) => {
                  const v = val(row, c);
                  return (
                    <span
                      key={c.key}
                      className={c.mono ? 'mono' : undefined}
                      title={c.title ? c.title(row) : exactTitle(row, c.key)}
                    >
                      {formatValue(v, c.share)}
                    </span>
                  );
                })}
              </div>
              {isOpen && expandable?.(row)}
            </Fragment>
          );
        })}
        {rows.length === 0 && (
          <div className="empty-state">No rows match the filters.</div>
        )}
      </div>
      {sorted.length > visible.length && (
        <button
          type="button"
          className="agg-more"
          onClick={() => setShown((n) => n + (props.limit ?? 500))}
        >
          Show more ({sorted.length - visible.length} left)
        </button>
      )}
    </div>
  );
}

const num = (key: string, label: string, share = false): Column => ({
  key,
  label,
  share,
});

const CLASS_COLUMNS: Column[] = [
  { key: 'game', label: 'Game' },
  { key: 'market_types', label: 'Market types' },
  { key: 'venue_pair', label: 'Venue pair' },
  num('pairs', 'Pairs'),
  num('events', 'Events'),
  num('disagreement_share', 'Disagreement share', true),
  num('joint_usable_h', 'Joint usable h'),
  num('disagreement_h', 'Disagreement h'),
  num('gap_gross_median', 'Gap gross median'),
  num('net_selected', 'Net selected'),
  num('net_sum', 'Net sum'),
  num('edge_per_set_median', 'Edge/set median'),
  num('executed_sum', 'Executed sum'),
  num('executed_unknown', 'Executed unknown'),
  num('settlement_review_net', 'Review episodes'),
  num('settlement_review_net_sum', 'Review net sum'),
];

const PAIR_COLUMNS: Column[] = [
  { key: 'game', label: 'Game' },
  { key: 'market_types', label: 'Market types' },
  { key: 'venue_pair', label: 'Venue pair' },
  { key: 'event_date', label: 'Date', mono: true },
  num('disagreement_share', 'Disagreement share', true),
  num('joint_usable_s', 'Joint usable s'),
  num('disagreement_s', 'Disagreement s'),
  num('gap_gross_median', 'Gap gross median'),
  num('net_selected', 'Net selected'),
  num('net_sum', 'Net sum'),
  num('edge_per_set_median', 'Edge/set median'),
  num('executed_sum', 'Executed sum'),
  num('executed_unknown', 'Executed unknown'),
  num('settlement_review_net', 'Review episodes'),
  num('settlement_review_net_sum', 'Review net sum'),
];

const classKey = (r: Row) => `${r.game}|${r.market_types}|${r.venue_pair}`;
const pairKey = (r: Row) => `${r.bundle_id}|${r.market_set}`;
const eventLink = (r: Row) => (
  <Link
    to={`/research/events/${String(r.bundle_id)}`}
    onClick={(e) => e.stopPropagation()}
  >
    {String(r.title ?? r.bundle_id)}
  </Link>
);

// ------------------------------------------------------------------ panels

function CoveragePanel(props: { aggregates: Aggregates }) {
  const view = useView(props.aggregates, 'coverage');
  if (view.error) return <ViewError error={view.error} />;
  if (!view.data) return <div className="empty-state">Loading coverage…</div>;
  const { population, coverage } = view.data;
  const statement = populationStatement(population ?? {});
  return (
    <section aria-label="Coverage" data-testid="agg-coverage">
      <dl className="corpus-strip corpus-meta">
        <div>
          <dt>Version</dt>
          <dd>
            <code>{props.aggregates.pointer.version}</code>
          </dd>
        </div>
        {Object.entries(coverage ?? {}).map(([key, value]) => (
          <div key={key}>
            <dt>{key.replace(/_/g, ' ')}</dt>
            <dd title={JSON.stringify(value)}>{describeCoverage(value)}</dd>
          </div>
        ))}
      </dl>
      {statement && (
        <p className="muted small" data-testid="agg-population">
          {statement}
        </p>
      )}
      <details className="muted small">
        <summary>Population</summary>
        <dl className="corpus-strip">
          {Object.entries(population ?? {})
            .filter(([, v]) => v !== statement)
            .map(([key, value]) => (
              <div key={key}>
                <dt>{key.replace(/_/g, ' ')}</dt>
                <dd>{describeCoverage(value)}</dd>
              </div>
            ))}
        </dl>
      </details>
    </section>
  );
}

function SiblingPanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const { aggregates, filters } = props;
  const classes = useView(aggregates, 'sibling_disagreement');
  const [wantPairs, setWantPairs] = useState(false);
  const pairs = useView(aggregates, 'sibling_pairs', wantPairs);
  const rows = useMemo(
    () => filterRows(classes.data?.rows ?? [], filters),
    [classes.data, filters],
  );
  const pairRows = useMemo(
    () => filterRows(pairs.data?.rows ?? [], filters),
    [pairs.data, filters],
  );
  return (
    <section aria-label="Sibling disagreement" data-testid="agg-siblings">
      <h2>Sibling disagreement</h2>
      <p className="muted small">
        Related market sets by game, market types and venue pair. Expand a class
        for its most-disagreeing pairs.
      </p>
      {classes.error ? (
        <ViewError error={classes.error} />
      ) : !classes.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <Notes doc={classes.data} />
          <p className="muted small">{rows.length} classes shown</p>
          <DataTable
            label="Sibling classes"
            columns={CLASS_COLUMNS.slice(1)}
            rows={rows}
            rowKey={classKey}
            first={(r) => <>{String(r.game ?? '—')}</>}
            expandable={(r) => (
              <div className="agg-top" data-testid="agg-top-pairs">
                <span className="reason">
                  Top pairs by disagreement share
                  {Array.isArray(r.relations) && r.relations.length > 0
                    ? ` · relations ${(r.relations as string[]).join(', ')}`
                    : ''}
                </span>
                <table className="readout">
                  <thead>
                    <tr>
                      <th>Event</th>
                      <th>Date</th>
                      <th>Market set</th>
                      <th>Share</th>
                      <th>Disagreement s</th>
                      <th>Net sum</th>
                    </tr>
                  </thead>
                  <tbody>
                    {((r.top_pairs as Row[] | undefined) ?? []).map((p) => (
                      <tr key={pairKey(p)}>
                        <td>
                          <Link to={`/research/events/${String(p.bundle_id)}`}>
                            {String(p.title ?? p.bundle_id)}
                          </Link>
                        </td>
                        <td className="mono">{formatValue(p.event_date)}</td>
                        <td className="mono">{formatValue(p.market_set)}</td>
                        <td title={exactTitle(p, 'disagreement_share')}>
                          {formatValue(p.disagreement_share, true)}
                        </td>
                        <td title={exactTitle(p, 'disagreement_s')}>
                          {formatValue(p.disagreement_s)}
                        </td>
                        <td title={exactTitle(p, 'net_sum')}>
                          {formatValue(p.net_sum)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          />
        </>
      )}
      <div className="research-filters" role="group" aria-label="All pairs">
        <button
          type="button"
          disabled={wantPairs}
          onClick={() => setWantPairs(true)}
        >
          Load all pairs
        </button>
        <span className="muted small">
          The full pair table can be tens of MB; it loads only on request.
        </span>
      </div>
      {wantPairs &&
        (pairs.error ? (
          <ViewError error={pairs.error} />
        ) : !pairs.data ? (
          <div className="empty-state">
            Loading and verifying sibling pairs…
          </div>
        ) : (
          <>
            <p className="muted small" data-testid="agg-pairs-count">
              {pairRows.length} of {pairs.data.rows.length} pairs shown
            </p>
            <DataTable
              label="Sibling pairs"
              columns={PAIR_COLUMNS}
              rows={pairRows}
              rowKey={pairKey}
              first={eventLink}
              firstLabel="Event"
              limit={500}
              initialSort={{ key: 'disagreement_share', desc: true }}
            />
          </>
        ))}
    </section>
  );
}

function EdgePanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const { aggregates, filters } = props;
  const view = useView(aggregates, 'edge_by_period');
  const rows = useMemo(
    () => filterRows(view.data?.rows ?? [], filters),
    [view.data, filters],
  );
  const charts = useMemo(() => {
    const labels = distinct(rows, 'period');
    const types = distinct(rows, 'market_types').slice(0, 8);
    const index = new Map(
      rows.map((r) => [`${r.market_types}|${r.period}`, r]),
    );
    const series = (key: string) =>
      types.map((t) => ({
        label: t,
        values: labels.map((p) => {
          const v = index.get(`${t}|${p}`)?.[key];
          return typeof v === 'number' ? v : null;
        }),
      }));
    return {
      labels,
      types: distinct(rows, 'market_types').length,
      edge: series('edge_per_set_median'),
      hour: series('net_per_market_hour'),
    };
  }, [rows]);
  const columns: Column[] = [
    { key: 'period', label: 'Period', mono: true },
    { key: 'market_types', label: 'Market types' },
    num('events', 'Events'),
    num('market_hours', 'Market hours'),
    num('net_selected', 'Net selected'),
    num('edge_per_set_median', 'Edge/set median'),
    num('edge_per_set_p90', 'Edge/set p90'),
    num('net_sum', 'Net sum'),
    num('net_per_market_hour', 'Net / market h'),
    num('executed_sum', 'Executed sum'),
    num('executed_per_market_hour', 'Executed / market h'),
    num('executed_unknown', 'Executed unknown'),
    num('settlement_review_net', 'Review episodes'),
    num('settlement_review_net_sum', 'Review net sum'),
    num('gross_selected', 'Gross selected'),
    num('disagreement_h', 'Disagreement h'),
  ];
  return (
    <section aria-label="Edge by period" data-testid="agg-edge">
      <h2>Edge by period</h2>
      {view.error ? (
        <ViewError error={view.error} />
      ) : !view.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <p className="muted small">
            Selected net episodes per {filters.period}. An empty period shows
            zero counts; its medians are dashes (no episodes), not missing rows.
          </p>
          <Notes doc={view.data} />
          {rows.length > 0 && (
            <>
              <AggregatesChart
                title="Edge per set, median"
                labels={charts.labels}
                series={charts.edge}
              />
              <AggregatesChart
                title="Net per market hour"
                labels={charts.labels}
                series={charts.hour}
              />
              {charts.types > 8 && (
                <p className="muted small">
                  Charts show the first 8 of {charts.types} market types; pick
                  types in the filter to choose.
                </p>
              )}
            </>
          )}
          <DataTable
            label="Edge by period"
            columns={columns}
            rows={rows}
            rowKey={(r) => `${r.period_kind}|${r.period}|${r.market_types}`}
            limit={500}
          />
        </>
      )}
    </section>
  );
}

function DurationPanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const { aggregates, filters } = props;
  const view = useView(aggregates, 'disagreement_duration_by_venue_pair');
  const rows = useMemo(
    () => filterRows(view.data?.rows ?? [], filters),
    [view.data, filters],
  );
  const thresholds = useMemo(() => {
    const out = new Set<number>();
    for (const r of view.data?.rows ?? [])
      for (const s of (r.share_ge as Row[] | undefined) ?? [])
        if (typeof s.threshold_ms === 'number') out.add(s.threshold_ms);
    return [...out].sort((a, b) => a - b);
  }, [view.data]);
  const entry = (r: Row, t: number) =>
    ((r.share_ge as Row[] | undefined) ?? []).find((s) => s.threshold_ms === t);
  const columns: Column[] = [
    { key: 'venue_pair', label: 'Venue pair' },
    { key: 'lens', label: 'Lens' },
    { key: 'kind', label: 'Kind' },
    num('episodes', 'Episodes'),
    num('duration_median_s', 'Median s'),
    num('duration_p75_s', 'p75 s'),
    num('duration_p90_s', 'p90 s'),
    num('duration_p99_s', 'p99 s'),
    num('duration_max_s', 'Max s'),
    ...thresholds.map(
      (t): Column => ({
        key: `share_ge_${t}`,
        label: `≥ ${t >= 1000 ? `${t / 1000} s` : `${t} ms`}`,
        share: true,
        get: (r) => entry(r, t)?.share ?? null,
        title: (r) => {
          const e = entry(r, t);
          return typeof e?.share_exact === 'string' ? e.share_exact : undefined;
        },
      }),
    ),
    num('censored_share', 'Censored', true),
    num('pair_hours', 'Pair hours'),
  ];
  return (
    <section aria-label="Disagreement duration" data-testid="agg-duration">
      <h2>Disagreement duration by venue pair</h2>
      {view.error ? (
        <ViewError error={view.error} />
      ) : !view.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <p className="muted small">
            Share of selected episodes lasting at least each threshold. Censored
            durations are lower bounds.
          </p>
          <Notes doc={view.data} />
          <DataTable
            label="Disagreement duration"
            columns={columns}
            rows={rows}
            rowKey={(r) => `${r.venue_pair}|${r.lens}|${r.kind}`}
          />
        </>
      )}
    </section>
  );
}

// ------------------------------------------------------------------ filters

function FilterBar(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
  change: (f: Partial<AggregateFilters>) => void;
}) {
  const { aggregates, filters, change } = props;
  const classes = useView(aggregates, 'sibling_disagreement');
  const duration = useView(aggregates, 'disagreement_duration_by_venue_pair');
  const edge = useView(aggregates, 'edge_by_period');
  const rows = classes.data?.rows ?? [];
  const games = distinct(rows, 'game');
  const types = distinct([...rows, ...(edge.data?.rows ?? [])], 'market_types');
  const pairs = distinct(
    [...rows, ...(duration.data?.rows ?? [])],
    'venue_pair',
  );
  const relations = distinct(rows, 'relations');
  const lenses = distinct(duration.data?.rows ?? [], 'lens');
  const kinds = distinct(duration.data?.rows ?? [], 'kind');
  const select = (
    label: string,
    value: string | null,
    options: string[],
    set: (v: string | null) => void,
  ) => (
    <label>
      {label}{' '}
      <select value={value ?? ''} onChange={(e) => set(e.target.value || null)}>
        <option value="">All</option>
        {value !== null && !options.includes(value) && <option>{value}</option>}
        {options.map((o) => (
          <option key={o}>{o}</option>
        ))}
      </select>
    </label>
  );
  return (
    <div
      className="research-filters"
      role="group"
      aria-label="Aggregate filters"
    >
      {select('Game', filters.game, games, (game) => change({ game }))}
      <label>
        Market types{' '}
        <select
          multiple
          size={Math.min(4, Math.max(2, types.length))}
          value={filters.types}
          onChange={(e) =>
            change({ types: [...e.target.selectedOptions].map((o) => o.value) })
          }
        >
          {types.map((t) => (
            <option key={t}>{t}</option>
          ))}
        </select>
      </label>
      {select('Venue pair', filters.pair, pairs, (pair) => change({ pair }))}
      {select('Relation', filters.relation, relations, (relation) =>
        change({ relation }),
      )}
      {select('Lens', filters.lens, lenses, (lens) => change({ lens }))}
      {select('Kind', filters.kind, kinds, (kind) => change({ kind }))}
      <label>
        Period{' '}
        <select
          value={filters.period}
          onChange={(e) =>
            change({ period: e.target.value === 'week' ? 'week' : 'day' })
          }
        >
          <option value="day">day</option>
          <option value="week">week</option>
        </select>
      </label>
      <label className="check">
        <input
          type="checkbox"
          checked={filters.review}
          onChange={(e) => change({ review: e.target.checked })}
        />
        Settlement review only
      </label>
      <button type="button" onClick={() => change({ ...EMPTY_FILTERS })}>
        Clear
      </button>
    </div>
  );
}

export function AggregatesTab() {
  const aggregates = useAggregates();
  const [params, setParams] = useSearchParams();
  const filters = parseAggregateFilters(params);
  const change = (patch: Partial<AggregateFilters>) =>
    setParams(withAggregateFilters(params, { ...filters, ...patch }), {
      replace: true,
    });
  if (aggregates.error) {
    const missing =
      aggregates.error instanceof AggregatesUnavailable &&
      /HTTP 404|not configured|not JSON/.test(aggregates.error.message);
    return missing ? (
      <div className="empty-state" data-testid="agg-unmounted">
        No aggregates mounted. Set RESEARCH_AGGREGATES_DIR to a
        replay.research.aggregate output (it must hold current.json); the events
        tab is unaffected.
      </div>
    ) : (
      <ViewError error={aggregates.error} />
    );
  }
  if (!aggregates.data)
    return (
      <div className="empty-state">Loading and verifying the aggregates…</div>
    );
  return (
    <>
      <CoveragePanel aggregates={aggregates.data} />
      <FilterBar
        aggregates={aggregates.data}
        filters={filters}
        change={change}
      />
      <SiblingPanel aggregates={aggregates.data} filters={filters} />
      <EdgePanel aggregates={aggregates.data} filters={filters} />
      <DurationPanel aggregates={aggregates.data} filters={filters} />
    </>
  );
}
