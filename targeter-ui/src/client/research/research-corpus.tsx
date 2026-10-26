import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { corpusFile, useCorpus, type Corpus } from './research-data';
import {
  corpusStrip,
  filterEvents,
  LENS_STATES,
  parseCorpusFilters,
  sortEvents,
  withCorpusFilters,
  type EventsIndex,
  type LensStateName,
} from './research-model';
import { AggregatesTab } from './research-aggregates';
import { parseTab, withTab, type TabName } from './aggregates-model';
import './research.css';

const decoder = new TextDecoder();

async function loadIndex(corpus: Corpus) {
  return JSON.parse(
    decoder.decode(await corpusFile(corpus, 'events.json')),
  ) as EventsIndex;
}

export function ResearchCorpusPage() {
  const [params, setParams] = useSearchParams();
  const tab = parseTab(params);
  const select = (next: TabName) =>
    setParams(withTab(params, next), { replace: true });
  return (
    <div className="research-page">
      <div className="page-heading">
        <span className="eyebrow">RESEARCH</span>
        <h1>{tab === 'aggregates' ? 'Aggregates' : 'Events × lenses'}</h1>
        <p>
          {tab === 'aggregates'
            ? 'Cross-event views from verified aggregate files. Values are shown as the documents carry them.'
            : 'Every committed corpus result and every lens, from verified files. Open an event to see its prices, lens layers and episodes.'}
        </p>
      </div>
      <div className="research-tabs" role="tablist" aria-label="Research">
        {(['aggregates', 'events'] as const).map((name) => (
          <button
            key={name}
            type="button"
            role="tab"
            aria-selected={tab === name}
            className={tab === name ? 'on' : undefined}
            onClick={() => select(name)}
          >
            {name === 'aggregates' ? 'Aggregates' : 'Events'}
          </button>
        ))}
      </div>
      {tab === 'aggregates' ? <AggregatesTab /> : <EventsTab />}
    </div>
  );
}

function EventsTab() {
  const corpus = useCorpus();
  const loaded = useQuery({
    queryKey: ['research', corpus.data?.pointer.version ?? '', 'index'],
    queryFn: () => loadIndex(corpus.data!),
    enabled: corpus.data !== undefined,
    staleTime: Number.POSITIVE_INFINITY,
    retry: false,
  });
  const error = corpus.error ?? loaded.error;
  return error ? (
    <div className="error-state" role="alert">
      {(error as Error).message}
    </div>
  ) : !corpus.data || !loaded.data ? (
    <div className="empty-state">Loading and verifying the corpus…</div>
  ) : (
    <CorpusView corpus={corpus.data} index={loaded.data} />
  );
}

const fmt = (value: number | null | undefined, digits = 2) =>
  value === null || value === undefined || Number.isNaN(value)
    ? '—'
    : value.toLocaleString('en-US', { maximumFractionDigits: digits });

function utcDate(ns: string | null): string {
  if (ns === null) return '—';
  return new Date(Number(BigInt(ns) / 1_000_000n))
    .toISOString()
    .slice(0, 16)
    .replace('T', ' ');
}

function CorpusView(props: { corpus: Corpus; index: EventsIndex }) {
  const { corpus, index } = props;
  const lenses = index.lenses.filter((l) => l.adapter === 'sdk_episodes');
  // The filters live in the URL, so a filtered list can be shared and reloaded.
  const [params, setParams] = useSearchParams();
  const filters = parseCorpusFilters(
    params,
    lenses.map((l) => l.lens),
  );
  const { lens, game, state: lensState, query } = filters;
  const setFilters = (change: Partial<typeof filters>) =>
    setParams(withCorpusFilters(params, { ...filters, ...change }), {
      replace: true,
    });
  const [sort, setSort] = useState<{ key: string; desc: boolean }>({
    key: 'capture_start_ns',
    desc: false,
  });
  const navigate = useNavigate();
  const games = [
    ...new Set(
      index.events
        .map((e) => e.game)
        .filter((g): g is string => typeof g === 'string'),
    ),
  ].sort();
  const filtered = useMemo(
    () =>
      filterEvents(index.events, {
        query,
        game,
        lens,
        lensState,
      }),
    [index.events, query, game, lens, lensState],
  );
  const strip = useMemo(
    () => corpusStrip(corpus.manifest, index.events),
    [corpus.manifest, index.events],
  );
  const rows = sortEvents(filtered.shown, sort.key, sort.desc);
  const header = (key: string, label: string, title?: string) => (
    <button
      type="button"
      className="sort"
      title={title}
      onClick={() =>
        setSort((s) => ({ key, desc: s.key === key ? !s.desc : true }))
      }
    >
      {label}
      {sort.key === key ? (sort.desc ? ' ↓' : ' ↑') : ''}
    </button>
  );
  return (
    <>
      <dl className="corpus-strip corpus-meta" aria-label="Corpus">
        <div>
          <dt>Version</dt>
          <dd>
            <code>{strip.version}</code>
          </dd>
        </div>
        <div>
          <dt>Inputs</dt>
          <dd>
            {strip.inputs
              .map((i) => `${i.keyPrefix} (${i.bundles})`)
              .join(', ')}
          </dd>
        </div>
        <div>
          <dt>Events</dt>
          <dd data-testid="events-by-state">
            {strip.events}
            {strip.eventsByState.length > 0 &&
              ` · ${strip.eventsByState
                .map(([k, v]) => `${k.replace('_', ' ')} ${v}`)
                .join(', ')}`}
          </dd>
        </div>
        <div>
          <dt>With a page</dt>
          <dd data-testid="events-with-page">{strip.withPage}</dd>
        </div>
        <div>
          <dt>Superseded</dt>
          <dd data-testid="superseded-by-state">
            {strip.supersededByState.length === 0
              ? 'none'
              : strip.supersededByState
                  .map(([k, v]) => `${k.replace('_', ' ')} ${v}`)
                  .join(', ')}
          </dd>
        </div>
      </dl>

      <div className="research-filters" role="group" aria-label="Events filter">
        <label>
          Lens{' '}
          <select
            value={lens}
            onChange={(e) => setFilters({ lens: e.target.value })}
          >
            {lenses.map((l) => (
              <option key={l.lens} value={l.lens}>
                {l.label}
              </option>
            ))}
          </select>
        </label>
        <label>
          Search{' '}
          <input
            className="wide"
            value={query}
            placeholder="title or bundle"
            onChange={(e) => setFilters({ query: e.target.value })}
          />
        </label>
        <label>
          Game{' '}
          <select
            value={game ?? ''}
            onChange={(e) => setFilters({ game: e.target.value || null })}
          >
            <option value="">All</option>
            {games.map((g) => (
              <option key={g}>{g}</option>
            ))}
          </select>
        </label>
        <label>
          Lens state{' '}
          <select
            value={lensState ?? ''}
            onChange={(e) =>
              setFilters({
                state: (e.target.value || null) as LensStateName | null,
              })
            }
          >
            <option value="">Any</option>
            {LENS_STATES.map((s) => (
              <option key={s} value={s}>
                {s.replace('_', ' ')}
              </option>
            ))}
          </select>
        </label>
        <span className="muted small">
          {rows.length} shown
          {filtered.hidden > 0 && ` · ${filtered.hidden} hidden by filter`}
        </span>
      </div>

      <div className="research-table-wrap">
        <div className="research-table" role="table" aria-label="Events">
          <div className="row head" role="row">
            <span>{header('title', 'Event')}</span>
            <span>{header('game', 'Game')}</span>
            <span>{header('capture_start_ns', 'Start (UTC)')}</span>
            <span>{header('book_count', 'Books')}</span>
            <span>Context · game state</span>
            {lenses.map((l) => (
              <span key={l.lens}>
                {header(
                  `${l.lens}_headline`,
                  l.lens.replace('_', ' '),
                  l.label,
                )}
              </span>
            ))}
          </div>
          {rows.map((e) => {
            const open = e.pack === 'ok';
            const problem =
              e.state !== 'ok' || e.pack !== 'ok'
                ? `${e.state}${e.pack ? ` · ${e.pack}` : ''}${e.message || e.pack_error ? `: ${e.message ?? e.pack_error}` : ''}`
                : null;
            return (
              <div
                key={e.bundle_id}
                role="row"
                className={`row${open ? ' link' : ''}`}
                onClick={() =>
                  open && navigate(`/research/events/${e.bundle_id}`)
                }
              >
                <span>
                  {open ? (
                    <Link
                      to={`/research/events/${e.bundle_id}`}
                      onClick={(ev) => ev.stopPropagation()}
                    >
                      {e.title ?? e.bundle_id}
                    </Link>
                  ) : (
                    (e.title ?? e.bundle_id)
                  )}
                  {e.title !== e.bundle_id && (
                    <span className="reason mono">{e.bundle_id}</span>
                  )}
                  {problem && <span className="reason">{problem}</span>}
                </span>
                <span>{e.game ?? '—'}</span>
                <span className="mono">{utcDate(e.capture_start_ns)}</span>
                <span>
                  {e.book_count ?? '—'}
                  {e.venues && (
                    <span className="reason">{e.venues.join(', ')}</span>
                  )}
                </span>
                <span>
                  <span className={`state-badge state-${e.context}`}>
                    context {e.context}
                  </span>
                  <span
                    className={`state-badge state-${e.game_state ?? 'none'}`}
                  >
                    {(e.game_state ?? '—').replace('_', ' ')}
                  </span>
                </span>
                {lenses.map((l) => {
                  const state = String(e[`${l.lens}_state`]);
                  const maxNet = e[`${l.lens}_max_net`];
                  return (
                    <span key={l.lens}>
                      {state === 'ok' ? (
                        <>
                          {e[`${l.lens}_headline`] ?? '—'}
                          {typeof maxNet === 'number' && (
                            <span className="reason">max {fmt(maxNet)}</span>
                          )}
                        </>
                      ) : (
                        <span
                          className={`state-badge state-${state}`}
                          title={String(e[`${l.lens}_error`] ?? '')}
                        >
                          {state.replace('_', ' ')}
                        </span>
                      )}
                    </span>
                  );
                })}
              </div>
            );
          })}
        </div>
      </div>
      <p className="muted small">
        Lens columns count the headline episode kind per event, all durations.
        Hover a failed or excluded badge for its reason.
      </p>
    </>
  );
}
