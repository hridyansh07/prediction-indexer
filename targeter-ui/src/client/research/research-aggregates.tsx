import { Fragment, useMemo, useState, type ReactNode } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { AggregatesChart } from './aggregates-chart';
import { useAggregates, useView } from './aggregates-data';
import {
  AGG_SECTIONS,
  CLASS_COLUMNS,
  COUNTED_ONCE_NOTE,
  PAIR_COLUMNS,
  PERIOD_COLUMNS,
  PHASE_COLUMNS,
  PHASE_DEFINITIONS,
  SETTLEMENT_COLUMNS,
  LATE_DEFINITIONS,
  formatMoney,
  SECTION_COPY,
  TOP_PAIR_COLUMNS,
  cellTitle,
  coverageCards,
  coverageTables,
  durationColumns,
  filterLabel,
  formatCell,
  isTextual,
  marketTypesLabel,
  parseAggSection,
  withAggSection,
  type AggSection,
  type Column,
} from './aggregates-labels';
import {
  AggregatesUnavailable,
  distinct,
  EMPTY_FILTERS,
  filterRows,
  parseAggregateFilters,
  populationStatement,
  sortRows,
  withAggregateFilters,
  type AggregateFilters,
  type Aggregates,
  type Row,
  type ViewDocument,
} from './aggregates-model';

/** Wraps ISO dates in a no-break span so a range never splits at a hyphen. */
function noBreakDates(text: string): ReactNode[] {
  return text.split(/(\d{4}-\d{2}-\d{2})/).map((part, i) =>
    i % 2 ? (
      <span key={i} className="nb">
        {part}
      </span>
    ) : (
      part
    ),
  );
}

function ViewError(props: { error: Error }) {
  return (
    <div className="error-state" role="alert">
      {props.error.message}
    </div>
  );
}

/** The data's own notes, folded away: the section text already says the essentials. */
function Notes(props: { doc: ViewDocument }) {
  const { notes } = props.doc;
  const lines = Array.isArray(notes)
    ? notes.map(String)
    : notes
      ? [String(notes)]
      : [];
  if (lines.length === 0) return null;
  return (
    <details className="muted small agg-notes">
      <summary>Technical notes from the data</summary>
      {lines.map((line, i) => (
        <span key={i} className="reason">
          {line}
        </span>
      ))}
    </details>
  );
}

/** A collapsible label -> explanation list for the columns of a table. */
function ColumnGuide(props: { columns: Column[]; name: string }) {
  return (
    <details className="agg-guide" open data-testid="agg-guide">
      <summary>What the columns mean</summary>
      <dl aria-label={`${props.name} columns`}>
        {props.columns.map((c) => (
          <div key={c.key}>
            <dt>{c.label}</dt>
            <dd>{c.help}</dd>
          </div>
        ))}
      </dl>
    </details>
  );
}

function SectionIntro(props: { section: AggSection }) {
  return (
    <>
      <h2>{SECTION_COPY[props.section].heading}</h2>
      <p className="agg-desc" data-testid="agg-desc">
        {SECTION_COPY[props.section].description}
      </p>
      <p className="muted small agg-counted">
        {props.section === 'settlement'
          ? 'Counted once across all lenses. Review episodes are included here; voided events are excluded.'
          : COUNTED_ONCE_NOTE}
      </p>
    </>
  );
}

/**
 * A sortable table in its own horizontal scroller. Cells never wrap or shrink, so
 * nothing overlaps; the first column stays put while the rest scrolls.
 */
function DataTable(props: {
  label: string;
  columns: Column[];
  rows: Row[];
  rowKey: (row: Row) => string;
  initialSort?: { key: string; desc: boolean };
  expandable?: (row: Row) => ReactNode;
  render?: Record<string, (row: Row) => ReactNode>;
  limit?: number;
  compact?: boolean;
}) {
  const { columns, rows, expandable, render } = props;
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
  const visible = sorted.slice(0, shown);
  return (
    <div className="agg-table-wrap">
      <div className="agg-scroll" tabIndex={0} aria-label={props.label}>
        <table className={`agg-grid${props.compact ? ' compact' : ''}`}>
          <thead>
            <tr>
              {columns.map((c, i) => (
                <th
                  key={c.key}
                  scope="col"
                  title={c.help}
                  className={`${i === 0 ? 'sticky ' : ''}${isTextual(c) ? 'txt' : ''}`}
                  aria-sort={
                    sort?.key === c.key
                      ? sort.desc
                        ? 'descending'
                        : 'ascending'
                      : undefined
                  }
                >
                  <button
                    type="button"
                    className="sort"
                    title={c.help}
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
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {visible.map((row) => {
              const key = props.rowKey(row);
              const isOpen = open === key;
              return (
                <Fragment key={key}>
                  <tr
                    className={expandable ? 'link' : undefined}
                    onClick={
                      expandable
                        ? () => setOpen(isOpen ? null : key)
                        : undefined
                    }
                  >
                    {columns.map((c, i) => (
                      <td
                        key={c.key}
                        className={`${i === 0 ? 'sticky ' : ''}${isTextual(c) ? 'txt' : ''}${c.kind === 'date' ? ' mono' : ''}`}
                        title={cellTitle(row, c)}
                      >
                        {i === 0 && expandable && (
                          <button
                            type="button"
                            className="sort agg-toggle"
                            aria-expanded={isOpen}
                            aria-label={
                              isOpen ? 'Collapse class' : 'Expand class'
                            }
                            onClick={(e) => {
                              e.stopPropagation();
                              setOpen(isOpen ? null : key);
                            }}
                          >
                            {isOpen ? '▾' : '▸'}
                          </button>
                        )}
                        {render?.[c.key]?.(row) ?? formatCell(row, c)}
                      </td>
                    ))}
                  </tr>
                  {isOpen && expandable && (
                    <tr className="expanded">
                      <td colSpan={columns.length}>
                        <div className="agg-top-wrap">{expandable(row)}</div>
                      </td>
                    </tr>
                  )}
                </Fragment>
              );
            })}
          </tbody>
        </table>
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
const TOP_RENDER = { title: eventLink };

// ------------------------------------------------------------------ panels

function CoveragePanel(props: { aggregates: Aggregates }) {
  const view = useView(props.aggregates, 'coverage');
  const settlement = useView(
    props.aggregates,
    'edge_by_settlement',
    !!props.aggregates.manifest.views.edge_by_settlement,
  );
  const [showExcluded, setShowExcluded] = useState(false);
  if (view.error) return <ViewError error={view.error} />;
  if (!view.data) return <div className="empty-state">Loading coverage…</div>;
  const { population, coverage } = view.data;
  const statement = populationStatement(population ?? {});
  const cards = coverageCards(
    coverage ?? {},
    population ?? {},
    props.aggregates.pointer.version,
  );
  const tables = coverageTables(coverage ?? {});
  const inputs = Array.isArray(population?.inputs)
    ? (population.inputs as Row[])
    : [];
  const excluded =
    (coverage?.excluded_events as { events?: Row[] } | undefined)?.events ?? [];
  return (
    <section aria-label="About this data" data-testid="agg-coverage">
      <h2>About this data</h2>
      {settlement.data?.totals && (
        <p data-testid="agg-settlement-headline">
          Paper net:{' '}
          <strong title={String(settlement.data.totals.net_sum_exact)}>
            {formatMoney(settlement.data.totals.net_sum)}
          </strong>
          {' · '}actual net (real payouts):{' '}
          <strong title={String(settlement.data.totals.actual_net_sum_exact)}>
            {formatMoney(settlement.data.totals.actual_net_sum)}
          </strong>
          {' · '}includes settlement review; modeled opportunity, not executed
          profit
        </p>
      )}
      {coverage?.excluded_events !== undefined && (
        <p>
          <a href="#excluded-events" onClick={() => setShowExcluded(true)}>
            {excluded.length} events excluded (voided)
          </a>
        </p>
      )}
      <div className="agg-cards">
        {cards.map((c) => (
          <div className="agg-card" key={c.key} title={c.title}>
            <span className="agg-card-label">{c.label}</span>
            <strong
              className={
                c.key === 'version' ? 'agg-card-value mono' : 'agg-card-value'
              }
            >
              {c.value}
            </strong>
            {c.sub && (
              <span className="agg-card-sub">{noBreakDates(c.sub)}</span>
            )}
          </div>
        ))}
      </div>
      {statement && (
        <p className="muted small" data-testid="agg-population">
          {statement}
        </p>
      )}
      {coverage?.excluded_events !== undefined && (
        <details
          id="excluded-events"
          className="agg-details"
          open={showExcluded}
          onToggle={(e) => setShowExcluded(e.currentTarget.open)}
          data-testid="agg-excluded-events"
        >
          <summary>Excluded events and reasons ({excluded.length})</summary>
          <table className="agg-mini">
            <thead>
              <tr>
                <th className="txt">Event</th>
                <th className="txt">Reason</th>
              </tr>
            </thead>
            <tbody>
              {excluded.map((row) => (
                <tr key={String(row.bundle_id)}>
                  <td className="txt">{eventLink(row)}</td>
                  <td className="txt">
                    {String(row.reason).replaceAll('_', ' ')}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </details>
      )}
      <details className="agg-details" data-testid="agg-coverage-details">
        <summary>Coverage details</summary>
        <div className="agg-covgrid">
          {tables.map((t) => (
            <div key={t.key} className="agg-covtable">
              <h3>{t.title}</h3>
              <table className="agg-mini">
                <thead>
                  <tr>
                    {t.columns.map((h, i) => (
                      <th
                        key={h}
                        scope="col"
                        className={i === t.columns.length - 1 ? '' : 'txt'}
                      >
                        {h}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {t.rows.map((r, i) => (
                    <tr key={i}>
                      {r.map((v, j) => (
                        <td key={j} className={j === r.length - 1 ? '' : 'txt'}>
                          {v}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ))}
          {inputs.length > 0 && (
            <div className="agg-covtable">
              <h3>Source corpora</h3>
              <table className="agg-mini">
                <thead>
                  <tr>
                    <th scope="col" className="txt">
                      Corpus
                    </th>
                    <th scope="col">Bundles</th>
                  </tr>
                </thead>
                <tbody>
                  {inputs.map((i) => (
                    <tr key={String(i.key_prefix)}>
                      <td
                        className="txt mono"
                        title={String(i.corpus_key ?? '')}
                      >
                        {String(i.key_prefix)}
                      </td>
                      <td>{String(i.bundles)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </details>
    </section>
  );
}

function ClassesPanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const { aggregates, filters } = props;
  const classes = useView(aggregates, 'sibling_disagreement');
  const rows = useMemo(
    () => filterRows(classes.data?.rows ?? [], filters),
    [classes.data, filters],
  );
  return (
    <section aria-label="Sibling disagreement" data-testid="agg-siblings">
      <SectionIntro section="classes" />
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
            columns={CLASS_COLUMNS}
            rows={rows}
            rowKey={classKey}
            expandable={(r) => (
              <div className="agg-top" data-testid="agg-top-pairs">
                <span className="reason">
                  Most-disagreeing market sets, by disagreement share
                  {Array.isArray(r.relations) && r.relations.length > 0
                    ? ` · relations: ${(r.relations as string[]).join(', ')}`
                    : ''}
                </span>
                <DataTable
                  label="Top pairs"
                  columns={TOP_PAIR_COLUMNS}
                  rows={(r.top_pairs as Row[] | undefined) ?? []}
                  rowKey={pairKey}
                  render={TOP_RENDER}
                  compact
                />
              </div>
            )}
          />
          <ColumnGuide columns={CLASS_COLUMNS} name="Sibling classes" />
        </>
      )}
    </section>
  );
}

function PairsPanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const { aggregates, filters } = props;
  // Mounted only while this section is open, so the ~12 MB document loads on demand.
  const pairs = useView(aggregates, 'sibling_pairs');
  const pairRows = useMemo(
    () => filterRows(pairs.data?.rows ?? [], filters),
    [pairs.data, filters],
  );
  return (
    <section aria-label="Sibling pairs" data-testid="agg-pairs">
      <SectionIntro section="pairs" />
      {pairs.error ? (
        <ViewError error={pairs.error} />
      ) : !pairs.data ? (
        <div className="empty-state">Loading and verifying sibling pairs…</div>
      ) : (
        <>
          <Notes doc={pairs.data} />
          <p className="muted small" data-testid="agg-pairs-count">
            {pairRows.length.toLocaleString('en-US')} of{' '}
            {pairs.data.rows.length.toLocaleString('en-US')} pairs shown
          </p>
          <DataTable
            label="Sibling pairs"
            columns={PAIR_COLUMNS}
            rows={pairRows}
            rowKey={pairKey}
            render={TOP_RENDER}
            limit={500}
            initialSort={{ key: 'disagreement_share', desc: true }}
          />
          <ColumnGuide columns={PAIR_COLUMNS} name="Sibling pairs" />
        </>
      )}
    </section>
  );
}

function PeriodPanel(props: {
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
        label: marketTypesLabel(t),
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
  return (
    <section aria-label="Edge by period" data-testid="agg-edge">
      <SectionIntro section="period" />
      {view.error ? (
        <ViewError error={view.error} />
      ) : !view.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <p className="muted small">
            Showing {filters.period === 'week' ? 'weeks' : 'days'}; switch with
            the Period filter. An empty period shows zero counts; its medians
            are dashes (no episodes), not missing rows.
          </p>
          <Notes doc={view.data} />
          {rows.length > 0 && (
            <>
              <AggregatesChart
                title="Edge per set, median (USD)"
                labels={charts.labels}
                series={charts.edge}
              />
              <AggregatesChart
                title="Net profit per market hour (USD)"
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
            columns={PERIOD_COLUMNS}
            rows={rows}
            rowKey={(r) => `${r.period_kind}|${r.period}|${r.market_types}`}
            limit={500}
          />
          <ColumnGuide columns={PERIOD_COLUMNS} name="Edge by period" />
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
  const columns = useMemo(() => durationColumns(thresholds), [thresholds]);
  return (
    <section aria-label="Disagreement duration" data-testid="agg-duration">
      <SectionIntro section="duration" />
      {view.error ? (
        <ViewError error={view.error} />
      ) : !view.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <Notes doc={view.data} />
          <DataTable
            label="Disagreement duration"
            columns={columns}
            rows={rows}
            rowKey={(r) => `${r.venue_pair}|${r.lens}|${r.kind}`}
          />
          <ColumnGuide columns={columns} name="Disagreement duration" />
        </>
      )}
    </section>
  );
}

function PhasePanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const view = useView(props.aggregates, 'edge_by_phase');
  const rows = useMemo(
    () => filterRows(view.data?.rows ?? [], props.filters),
    [view.data, props.filters],
  );
  return (
    <section aria-label="Edge by phase" data-testid="agg-phase">
      <SectionIntro section="phase" />
      {view.error ? (
        <ViewError error={view.error} />
      ) : !view.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <Notes doc={view.data} />
          <DataTable
            label="Edge by phase"
            columns={PHASE_COLUMNS}
            rows={rows}
            rowKey={(r) => `${r.lens}|${r.pairing_class}|${r.phase}`}
          />
          <ColumnGuide columns={PHASE_COLUMNS} name="Edge by phase" />
          <details className="agg-guide" data-testid="agg-phase-guide">
            <summary>What the phases mean (in precedence order)</summary>
            <dl>
              {Object.entries(PHASE_DEFINITIONS).map(([phase, definition]) => (
                <div key={phase}>
                  <dt>{phase.replaceAll('_', ' ')}</dt>
                  <dd>{definition}</dd>
                </div>
              ))}
            </dl>
          </details>
        </>
      )}
    </section>
  );
}

function SettlementPanel(props: {
  aggregates: Aggregates;
  filters: AggregateFilters;
}) {
  const view = useView(props.aggregates, 'edge_by_settlement');
  const rows = useMemo(
    () => filterRows(view.data?.rows ?? [], props.filters),
    [view.data, props.filters],
  );
  return (
    <section aria-label="Edge by settlement" data-testid="agg-settlement">
      <SectionIntro section="settlement" />
      {view.error ? (
        <ViewError error={view.error} />
      ) : !view.data ? (
        <div className="empty-state">Loading…</div>
      ) : (
        <>
          <Notes doc={view.data} />
          <DataTable
            label="Edge by settlement"
            columns={SETTLEMENT_COLUMNS}
            rows={rows}
            rowKey={(r) => `${r.lens}|${r.pairing_class}|${r.phase}|${r.late}`}
          />
          <ColumnGuide columns={SETTLEMENT_COLUMNS} name="Edge by settlement" />
          <dl className="agg-guide" data-testid="agg-late-guide">
            {Object.entries(LATE_DEFINITIONS).map(([late, definition]) => (
              <div key={late}>
                <dt>{late.replaceAll('_', ' ')}</dt>
                <dd>{definition}</dd>
              </div>
            ))}
          </dl>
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
    field: string,
    value: string | null,
    options: string[],
    set: (v: string | null) => void,
  ) => (
    <label>
      {label}{' '}
      <select value={value ?? ''} onChange={(e) => set(e.target.value || null)}>
        <option value="">All</option>
        {value !== null && !options.includes(value) && (
          <option value={value}>{filterLabel(field, value)}</option>
        )}
        {options.map((o) => (
          <option key={o} value={o}>
            {filterLabel(field, o)}
          </option>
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
      {select('Game', 'game', filters.game, games, (game) => change({ game }))}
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
            <option key={t} value={t}>
              {filterLabel('types', t)}
            </option>
          ))}
        </select>
      </label>
      {select('Venue pair', 'pair', filters.pair, pairs, (pair) =>
        change({ pair }),
      )}
      {select('Relation', 'relation', filters.relation, relations, (relation) =>
        change({ relation }),
      )}
      {select('Strategy', 'lens', filters.lens, lenses, (lens) =>
        change({ lens }),
      )}
      {select('Kind', 'kind', filters.kind, kinds, (kind) => change({ kind }))}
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
  const section = parseAggSection(params);
  return (
    <>
      <CoveragePanel aggregates={aggregates.data} />
      <FilterBar
        aggregates={aggregates.data}
        filters={filters}
        change={change}
      />
      <div
        className="agg-switch"
        role="group"
        aria-label="Aggregate section"
        data-testid="agg-switch"
      >
        {AGG_SECTIONS.map((s) => (
          <button
            key={s}
            type="button"
            aria-pressed={s === section}
            className={s === section ? 'on' : undefined}
            onClick={() =>
              setParams(withAggSection(params, s), { replace: true })
            }
          >
            {SECTION_COPY[s].label}
          </button>
        ))}
      </div>
      {section === 'classes' && (
        <ClassesPanel aggregates={aggregates.data} filters={filters} />
      )}
      {section === 'pairs' && (
        <PairsPanel aggregates={aggregates.data} filters={filters} />
      )}
      {section === 'period' && (
        <PeriodPanel aggregates={aggregates.data} filters={filters} />
      )}
      {section === 'duration' && (
        <DurationPanel aggregates={aggregates.data} filters={filters} />
      )}
      {section === 'phase' && (
        <PhasePanel aggregates={aggregates.data} filters={filters} />
      )}
      {section === 'settlement' && (
        <SettlementPanel aggregates={aggregates.data} filters={filters} />
      )}
    </>
  );
}
