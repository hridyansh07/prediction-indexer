import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type ReactNode,
} from 'react';
import {
  Link,
  NavLink,
  Outlet,
  useLocation,
  useOutletContext,
  useSearchParams,
} from 'react-router-dom';
import { REPORT_BASE, useIndex, useSlice } from './report-data';
import {
  BLOCKS,
  BOUNDS,
  CELLS,
  count,
  DIRECTIONS,
  readView,
  ReportError,
  SCENARIOS,
  size,
  viewQuery,
  type Block,
  type BlockSummary,
  type Direction,
  type GameRef,
  type ReportIndex,
  type Slice,
  type View,
} from './report-format';
import {
  blockName,
  boundName,
  cellName,
  minimumName,
  scenarioName,
  VENUES,
} from './labels';

const PARAM: Record<keyof View, string> = {
  block: 'games',
  scenario: 'fee',
  cell: 'speed',
  path: 'fills',
  direction: 'side',
};

export interface Report {
  index: ReportIndex;
  games: Map<string, GameRef>;
  view: View;
  block: BlockSummary;
  setView: (change: Partial<View>) => void;
  query: string;
}

export const useReportView = () => useOutletContext<Report>();

const stored = () => {
  try {
    return localStorage.getItem('maker-theme');
  } catch {
    return null;
  }
};

/** The maker pages follow the system theme until the reader picks one. */
function useTheme() {
  const [choice, setChoice] = useState(stored);
  const [system, setSystem] = useState(
    () => matchMedia('(prefers-color-scheme: light)').matches,
  );
  useEffect(() => {
    const query = matchMedia('(prefers-color-scheme: light)');
    const change = () => setSystem(query.matches);
    query.addEventListener('change', change);
    return () => query.removeEventListener('change', change);
  }, []);
  const theme = choice ?? (system ? 'light' : 'dark');
  useEffect(() => {
    // The Universe pages are dark only, so the choice leaves with this page.
    document.documentElement.dataset.maker = theme;
    return () => {
      delete document.documentElement.dataset.maker;
    };
  }, [theme]);
  const toggle = () => {
    const next = theme === 'light' ? 'dark' : 'light';
    setChoice(next);
    try {
      localStorage.setItem('maker-theme', next);
    } catch {
      // Private windows may refuse storage; the choice then lasts for this visit.
    }
  };
  return { theme, toggle };
}

const PAGES = [
  { to: '/maker', name: 'Decision', end: true },
  { to: '/maker/results', name: 'Results' },
  { to: '/maker/orders', name: 'Orders' },
  { to: '/maker/hedging', name: 'Hedging' },
  { to: '/maker/risk', name: 'Risk and data' },
  { to: '/maker/games', name: 'Games' },
];

export function MakerLayout() {
  const { theme, toggle } = useTheme();
  const tabs = useRef<HTMLElement>(null);
  const index = useIndex();
  const [params, setParams] = useSearchParams();
  const { pathname } = useLocation();
  const games = useMemo(
    () => new Map((index.data?.games ?? []).map((g) => [g.id, g])),
    [index.data],
  );
  useEffect(() => {
    window.scrollTo(0, 0);
    // On a phone the tabs scroll sideways; keep the open one in sight.
    const open = tabs.current?.querySelector<HTMLElement>('.active');
    if (open && tabs.current) tabs.current.scrollLeft = open.offsetLeft - 60;
  }, [pathname]);
  const query = viewQuery(params);
  let body: ReactNode;
  if (index.isPending) body = <Loading what="the report" />;
  else if (index.isError) body = <Problem error={index.error} />;
  else {
    const view = readView(params, index.data);
    const setView = (change: Partial<View>) =>
      setParams(
        (now) => {
          const next = new URLSearchParams(now);
          for (const [name, value] of Object.entries(change))
            next.set(PARAM[name as keyof View], value);
          return next;
        },
        { replace: true, preventScrollReset: true },
      );
    const report: Report = {
      index: index.data,
      games,
      view,
      setView,
      query,
      block: index.data.blocks.find((b) => b.block === view.block)!,
    };
    body = (
      <>
        <Source report={index.data} />
        <Outlet context={report} />
      </>
    );
  }
  return (
    <div className="mk">
      <div className="mk-bar-top">
        <nav aria-label="Hedged maker" ref={tabs}>
          {PAGES.map((page) => (
            <NavLink key={page.to} to={page.to + query} end={page.end}>
              {page.name}
            </NavLink>
          ))}
        </nav>
        <button type="button" className="mk-button" onClick={toggle}>
          {theme === 'light' ? 'Dark' : 'Light'}
          <span> theme</span>
        </button>
      </div>
      {body}
    </div>
  );
}

function Source({ report }: { report: ReportIndex }) {
  const { kind, label, note } = report.source;
  if (kind === 'replay' && !note) return null;
  return (
    <p className={`mk-source ${kind}`} role="note">
      <strong>{label}.</strong> {note}
    </p>
  );
}

export function PageTitle({
  title,
  children,
}: {
  title: string;
  children: ReactNode;
}) {
  useEffect(() => {
    const before = document.title;
    document.title = `${title} · Hedged maker`;
    return () => {
      document.title = before;
    };
  }, [title]);
  return (
    <header className="mk-title">
      <h1>{title}</h1>
      <p>{children}</p>
    </header>
  );
}

export const Loading = ({ what }: { what: string }) => (
  <div className="mk-loading" role="status">
    <span>Loading {what}</span>
    <i />
    <i />
    <i />
  </div>
);

export function Problem({ error }: { error: Error }) {
  const missing = error instanceof ReportError && error.reason === 'missing';
  return (
    <section className="mk-problem" role="alert">
      <h2>
        {missing ? 'No report is connected' : 'This report cannot be shown'}
      </h2>
      <p>{error.message}</p>
      {missing && (
        <>
          <p>
            {REPORT_BASE
              ? `This page looks for its data at ${REPORT_BASE}. Create some, then start the site with it:`
              : 'Results are never part of the published site. Create a report on your machine and start the site with it:'}
          </p>
          <pre>
            {`python -m replay.maker_report synthetic --out /tmp/maker-report
MAKER_REPORT_DIR=/tmp/maker-report yarn workspace prediction-indexer-targeter-ui dev`}
          </pre>
        </>
      )}
    </section>
  );
}

function Choice<T extends string>({
  legend,
  value,
  options,
  choose,
}: {
  legend: string;
  value: T;
  options: { value: T; name: string; disabled?: boolean }[];
  choose: (value: T) => void;
}) {
  return (
    <fieldset className="mk-choice">
      <legend>{legend}</legend>
      <div>
        {options.map((o) => (
          <label key={o.value} className={o.disabled ? 'off' : ''}>
            <input
              type="radio"
              name={legend}
              checked={o.value === value}
              disabled={o.disabled}
              onChange={() => choose(o.value)}
            />
            <span>{o.name}</span>
          </label>
        ))}
      </div>
    </fieldset>
  );
}

/** One row of choices that every figure below it follows. */
export function ViewBar({
  side = false,
  block = true,
}: {
  side?: boolean;
  block?: boolean;
}) {
  const { index, view, setView } = useReportView();
  const shown = (b: Block) =>
    index.blocks.find((x) => x.block === b)?.games_shown ?? 0;
  return (
    <div className="mk-view" role="group" aria-label="What to show">
      {side && (
        <Choice
          legend="Post on"
          value={view.direction}
          options={DIRECTIONS.map((d) => ({ value: d, name: VENUES[d].maker }))}
          choose={(direction) => setView({ direction })}
        />
      )}
      {block && (
        <Choice
          legend="Games"
          value={view.block}
          options={BLOCKS.map((b) => ({
            value: b,
            name: blockName[b].replace(' games', ''),
            disabled: !shown(b),
          }))}
          choose={(b) => setView({ block: b })}
        />
      )}
      <Choice
        legend="Fill assumption"
        value={view.path}
        options={BOUNDS.map((b) => ({ value: b, name: boundName[b] }))}
        choose={(path) => setView({ path })}
      />
      <Choice
        legend="Kalshi maker fee"
        value={view.scenario}
        options={SCENARIOS.map((s) => ({ value: s, name: scenarioName[s] }))}
        choose={(scenario) => setView({ scenario })}
      />
      <label className="mk-choice select">
        <span>Delay, post / hedge</span>
        <select
          value={view.cell}
          onChange={(e) => setView({ cell: e.target.value })}
        >
          {CELLS.map((c) => (
            <option key={c} value={c}>
              {cellName(c)}
            </option>
          ))}
        </select>
      </label>
    </div>
  );
}

/** What stands between these numbers and a conclusion. Shown before any result. */
export function Caveats({ slice }: { slice: Slice }) {
  const { index, games, query } = useReportView();
  const unknown = slice.quality.unknown_games;
  const breaches = slice.notices.filter((n) => n.kind === 'breach');
  const have: Record<string, string> = {
    eligible_games: count(slice.games_counted),
    active_games: count(slice.active_games),
    filled_orders: count(slice.totals.event.filled_orders ?? 0),
    filled_units: size(slice.totals.event.filled),
  };
  const link = (id: string) => {
    const game = games.get(id);
    return game ? (
      <Link
        key={id}
        to={`/maker/games/${game.key}${withSide(query, slice.direction)}`}
      >
        {game.label}
      </Link>
    ) : (
      id
    );
  };
  // The empty box keeps both sides on the same rows.
  if (!slice.thin.length && !unknown.length && !breaches.length)
    return <div className="mk-clear" />;
  return (
    <ul className="mk-caveats">
      {unknown.length > 0 && (
        <li className="serious">
          <b>The total is unknown.</b>{' '}
          {unknown.length === 1
            ? 'One game has'
            : `${count(unknown.length)} games have`}{' '}
          a position nobody can see, because the recording broke off:{' '}
          {link(unknown[0])}
          {unknown.length > 1 && ' and others'}. Sums below cover the known part
          only.
        </li>
      )}
      {breaches.length > 0 && (
        <li className="serious">
          <b>A hard limit was broken</b> in {link(breaches[0].game)}.
        </li>
      )}
      {slice.thin.length > 0 && (
        <li>
          <b>Too small a sample to conclude anything.</b> It has{' '}
          {slice.thin
            .map(
              (name) =>
                `${have[name]} of ${count(index.minimums[slice.path === 'P' && name === 'active_games' ? 'active_games_pessimistic' : name])} ${minimumName(name)}`,
            )
            .join(', ')}
          .
        </li>
      )}
    </ul>
  );
}

export function withSide(query: string, direction: Direction): string {
  const params = new URLSearchParams(query);
  params.set('side', direction);
  return `?${params.toString()}`;
}

/**
 * Both directions next to each other, each loading its own slice. `rows` is the number
 * of blocks in each side, which line up across the page.
 */
export function BothSides({
  rows,
  children,
}: {
  rows: number;
  children: (slice: Slice) => ReactNode;
}) {
  return (
    <div className="mk-sides" style={{ '--rows': rows } as CSSProperties}>
      {DIRECTIONS.map((d) => (
        <Side key={d} direction={d}>
          {children}
        </Side>
      ))}
    </div>
  );
}

function Side({
  direction,
  children,
}: {
  direction: Direction;
  children: (slice: Slice) => ReactNode;
}) {
  const { view } = useReportView();
  const slice = useSlice(view, direction);
  const { maker, hedge } = VENUES[direction];
  return (
    <section
      className="mk-side"
      aria-label={`Post on ${maker}, hedge on ${hedge}`}
    >
      <h2>
        Post on {maker} <span>hedge on {hedge}</span>
      </h2>
      {slice.isError ? (
        <Problem error={slice.error} />
      ) : !slice.data ? (
        <Loading what="results" />
      ) : (
        <div className={`mk-rows ${slice.isPlaceholderData ? 'mk-stale' : ''}`}>
          {children(slice.data)}
        </div>
      )}
    </section>
  );
}

export function Section({
  title,
  note,
  children,
}: {
  title: string;
  note?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className="mk-section">
      <h3>{title}</h3>
      {note && <p className="mk-note">{note}</p>}
      {children}
    </section>
  );
}
