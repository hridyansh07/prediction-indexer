import { useMemo } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import {
  Caveats,
  Loading,
  PageTitle,
  Problem,
  useReportView,
  ViewBar,
  withSide,
} from './layout';
import { useSlice } from './report-data';
import {
  count,
  FAMILIES,
  GAME_SHOWS,
  isNegative,
  isZero,
  money,
  selectGames,
  share,
  size,
  unpack,
  type Decimal,
  type Named,
} from './report-format';
import { familyName, sportName, VENUES } from './labels';

const SHOWS: Record<string, string> = {
  all: 'All games',
  filled: 'With fills',
  losing: 'Losing',
  problem: 'With a problem',
};

export function GamesPage() {
  const { games, view, query } = useReportView();
  const slice = useSlice(view, view.direction);
  const [params, setParams] = useSearchParams();
  const set = (changes: Record<string, string>) =>
    setParams(
      (now) => {
        const next = new URLSearchParams(now);
        for (const [name, value] of Object.entries(changes))
          if (value) next.set(name, value);
          else next.delete(name);
        return next;
      },
      { replace: true, preventScrollReset: true },
    );
  const family = FAMILIES.find((f) => f === params.get('market')) ?? '';
  const end = family ? `_${family}` : '';
  const show = GAME_SHOWS.find((s) => s === params.get('show')) ?? 'all';
  const [sort, turn] = (params.get('sort') ?? 'start').split('-');
  const columns = [
    { key: 'game', name: 'Game' },
    { key: `orders${end}`, name: 'Orders' },
    { key: `filled${end}`, name: 'Filled' },
    { key: 'on_time_share', name: 'In time' },
    { key: 'peak_stress', name: 'Worst loss' },
    { key: `conditional${end}`, name: 'Net result' },
  ];
  const known = ['start', ...columns.map((c) => c.key)];
  const active = known.includes(sort) ? sort : 'start';
  const rows = useMemo(
    () =>
      slice.data
        ? selectGames(unpack(slice.data.columns, slice.data.games), games, {
            query: params.get('q') ?? '',
            sport: params.get('sport') ?? '',
            family,
            show,
            sort: active,
            descending: turn === 'down',
          })
        : [],
    [slice.data, games, params, family, show, active, turn],
  );
  const sports = [...new Set([...games.values()].map((g) => g.sport))].sort();
  const reset = () => set({ q: '', sport: '', show: '', market: '' });
  const flip = (key: string) =>
    set({
      sort:
        active === key
          ? `${key}-${turn === 'down' ? 'up' : 'down'}`
          : `${key}-${key === 'game' ? 'up' : 'down'}`,
    });
  return (
    <>
      <PageTitle title="Games">
        Every game in the report. Open one to follow its fills and hedges one by
        one. {VENUES[view.direction].short} and hedge on{' '}
        {VENUES[view.direction].hedge}.
      </PageTitle>
      <ViewBar side />
      {slice.data && <Caveats slice={slice.data} />}
      <div className="mk-filters">
        <label className="grow">
          <span>Find a team</span>
          <input
            type="search"
            value={params.get('q') ?? ''}
            onChange={(e) => set({ q: e.target.value })}
          />
        </label>
        <label>
          <span>Sport</span>
          <select
            value={params.get('sport') ?? ''}
            onChange={(e) => set({ sport: e.target.value })}
          >
            <option value="">All sports</option>
            {sports.map((s) => (
              <option key={s} value={s}>
                {sportName(s)}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span>Market</span>
          <select
            value={family}
            onChange={(e) => set({ market: e.target.value, sort: '' })}
          >
            <option value="">All markets</option>
            {FAMILIES.map((f) => (
              <option key={f} value={f}>
                {familyName(f)}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span>Show</span>
          <select
            value={show}
            onChange={(e) =>
              set({ show: e.target.value === 'all' ? '' : e.target.value })
            }
          >
            {GAME_SHOWS.map((s) => (
              <option key={s} value={s}>
                {SHOWS[s]}
              </option>
            ))}
          </select>
        </label>
        <label className="narrow-only">
          <span>Order by</span>
          <select
            value={`${active}-${turn === 'down' ? 'down' : 'up'}`}
            onChange={(e) => set({ sort: e.target.value })}
          >
            <option value="start-up">Start time</option>
            <option value={`conditional${end}-down`}>Best result</option>
            <option value={`conditional${end}-up`}>Worst result</option>
            <option value={`filled${end}-down`}>Most filled</option>
            <option value="peak_stress-down">Highest risk</option>
            {![
              'start-up',
              `conditional${end}-down`,
              `conditional${end}-up`,
              `filled${end}-down`,
              'peak_stress-down',
            ].includes(`${active}-${turn === 'down' ? 'down' : 'up'}`) && (
              <option value={`${active}-${turn === 'down' ? 'down' : 'up'}`}>
                {columns.find((c) => c.key === active)?.name ??
                  'Start time, latest first'}
              </option>
            )}
          </select>
        </label>
      </div>
      {slice.isError ? (
        <Problem error={slice.error} />
      ) : !slice.data ? (
        <Loading what="the games" />
      ) : (
        <div className={slice.isPlaceholderData ? 'mk-stale' : ''}>
          <p className="mk-quiet" role="status">
            {count(rows.length)} of {count(slice.data.games_shown)} games
            {family && '. “In time” and “Worst loss” cover all markets'}
          </p>
          {rows.length === 0 ? (
            <div className="mk-empty">
              <p>No game matches these filters.</p>
              <button type="button" className="mk-button" onClick={reset}>
                Clear filters
              </button>
            </div>
          ) : (
            <table className="mk-games">
              <thead>
                <tr>
                  {columns.map((c) => (
                    <th
                      scope="col"
                      key={c.key}
                      aria-sort={
                        active === c.key
                          ? turn === 'down'
                            ? 'descending'
                            : 'ascending'
                          : undefined
                      }
                    >
                      <button type="button" onClick={() => flip(c.key)}>
                        {c.name}
                        <i aria-hidden="true">
                          {active === c.key
                            ? turn === 'down'
                              ? '▾'
                              : '▴'
                            : ''}
                        </i>
                      </button>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rows.map(({ row, game }) => (
                  <tr key={game.id}>
                    <th scope="row">
                      <Link
                        to={`/maker/games/${game.key}${withSide(query, view.direction)}`}
                      >
                        {game.label}
                      </Link>
                      <small>
                        {sportName(game.sport)}, {day(game.start)}
                      </small>
                      <Tags row={row} />
                    </th>
                    <td data-name="Orders">
                      {count(Number(row[`orders${end}`]))}
                    </td>
                    <td data-name="Filled">
                      {size(String(row[`filled${end}`]))}
                    </td>
                    <td data-name="In time">
                      {row.on_time_share === null ? (
                        <span className="mk-none">no fills</span>
                      ) : (
                        share(row.on_time_share as Decimal)
                      )}
                    </td>
                    <td data-name="Worst loss">
                      {money(row.peak_stress as Decimal)}
                    </td>
                    <td data-name="Net result" className="mk-result">
                      <Net
                        net={row[`net${end}`] as Decimal | null}
                        known={String(row[`conditional${end}`])}
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}
    </>
  );
}

function Net({ net, known }: { net: Decimal | null; known: Decimal }) {
  if (net === null)
    return (
      <>
        Unknown<small>known part {money(known)}</small>
      </>
    );
  return (
    <span className={isZero(net) ? 'mk-none' : isNegative(net) ? 'neg' : 'pos'}>
      {money(net)}
    </span>
  );
}

function Tags({ row }: { row: Named }) {
  const tags = [
    Number(row.breaches) > 0 && ['serious', 'Limit broken'],
    row.incomplete === true && ['serious', 'Unknown exposure'],
    Number(row.stops) > 0 && ['', 'Stopped early'],
    !row.eligible && ['', 'Not tradable'],
  ].filter((t): t is string[] => Array.isArray(t));
  if (!tags.length) return null;
  return (
    <span className="mk-tags">
      {tags.map(([tone, text]) => (
        <span key={text} className={tone}>
          {text}
        </span>
      ))}
    </span>
  );
}

export const day = (iso: string) =>
  `${new Date(iso).toLocaleString('en-GB', { timeZone: 'UTC', day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })} UTC`;
