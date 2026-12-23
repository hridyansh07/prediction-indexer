import { useMemo } from 'react';
import { useNavigate } from 'react-router-dom';
import { Bars, Bridge, GameColumns, Matrix } from './charts';
import {
  BothSides,
  Caveats,
  PageTitle,
  Section,
  useReportView,
  ViewBar,
  withSide,
} from './layout';
import {
  BASE_CELL,
  count,
  DIRECTIONS,
  FAMILIES,
  isNegative,
  isZero,
  money,
  plot,
  plural,
  SCENARIOS,
  signedMoney,
  size,
  unpack,
  type Direction,
  type Named,
  type Scenario,
  type Slice,
} from './report-format';
import {
  cellName,
  familyName,
  scenarioName,
  sportName,
  VENUES,
} from './labels';

export function ResultsPage() {
  const { index, block, view, setView } = useReportView();
  const overview = useMemo(
    () => unpack(index.overview_columns, block.overview),
    [index, block],
  );
  const scale = Math.max(
    ...overview.map((r) => Math.abs(Number(r.conditional))),
  );
  return (
    <>
      <PageTitle title="Results">
        What the strategy would have earned in the recorded games, with every
        dollar accounted for. All fills are modelled.
      </PageTitle>
      <ViewBar />
      <BothSides rows={3}>
        {(slice) => (
          <>
            <Caveats slice={slice} />
            <Headline slice={slice} />
            <Section
              title="Where the money went"
              note="Rounded to the cent, so lines may miss the total by a cent or two. Hover over an amount for every digit."
            >
              <Bridge figures={slice.totals.event} />
            </Section>
          </>
        )}
      </BothSides>
      <Section
        title="How much the assumptions matter"
        note="Net result under every delay and fill assumption. Pick a cell to show it everywhere. The first number is the delay on our posted orders, the second on our hedges."
      >
        <div className="mk-matrices">
          {DIRECTIONS.map((d) => (
            <div key={d}>
              <h4>{VENUES[d].short}</h4>
              <div className="mk-matrix-pair">
                {SCENARIOS.map((s) => (
                  <Matrix
                    key={s}
                    caption={`Kalshi maker fee ${scenarioName[s].toLowerCase()}`}
                    scale={scale}
                    selected={view.scenario === s ? view : null}
                    choose={(cell, path) =>
                      setView({ scenario: s, cell, path })
                    }
                    read={(cell, path) => at(overview, d, s, cell, path)}
                  />
                ))}
              </div>
            </div>
          ))}
        </div>
      </Section>
      <BothSides rows={4}>
        {(slice) => (
          <>
            <Section
              title="Game by game"
              note="Worst to best. A hollow bar has unknown exposure."
            >
              <Games slice={slice} />
            </Section>
            <Section title="By market">
              <Bars
                signed
                rows={FAMILIES.map((f) => ({
                  key: f,
                  name: (
                    <>
                      {familyName(f)}
                      <small>{size(slice.totals[f].filled)} filled</small>
                    </>
                  ),
                  value: plot(slice.totals[f].conditional),
                  text: known(slice.totals[f]),
                }))}
              />
            </Section>
            <Section title="By sport">
              <Bars
                signed
                rows={slice.sports.map((s) => ({
                  key: s.sport,
                  name: (
                    <>
                      {sportName(s.sport)}
                      <small>
                        fills in {count(s.active_games)} of{' '}
                        {plural(s.games, 'game')}
                      </small>
                    </>
                  ),
                  value: plot(s.conditional),
                  text: known(s),
                }))}
              />
            </Section>
            <Section
              title="With and without the hedge"
              note="Without a hedge, the same fills are valued at the worst way each game could end. That is a floor, not what an unhedged trader would earn."
            >
              <Unhedged slice={slice} />
            </Section>
          </>
        )}
      </BothSides>
    </>
  );
}

const known = (f: { net: string | null; conditional: string }) =>
  f.net === null ? `${money(f.conditional)} known` : money(f.net);

function at(
  rows: Named[],
  d: Direction,
  s: Scenario,
  cell: string,
  path: string,
) {
  const row = rows.find(
    (r) =>
      r.direction === d &&
      r.scenario === s &&
      r.cell === cell &&
      r.path === path,
  );
  return row
    ? {
        net: row.net as string | null,
        known: String(row.conditional),
        orders: Number(row.filled_orders),
      }
    : null;
}

function Headline({ slice }: { slice: Slice }) {
  const all = slice.totals.event;
  const tone =
    all.net === null
      ? ''
      : isNegative(all.conditional)
        ? 'neg'
        : isZero(all.conditional)
          ? ''
          : 'pos';
  return (
    <div className="mk-headline">
      <p className={`mk-figure ${tone}`}>
        {all.net === null ? 'Unknown' : signedMoney(all.net)}
      </p>
      <p>
        {all.net === null
          ? `The known part is ${signedMoney(all.conditional)}. `
          : slice.net_per_game !== null
            ? `${signedMoney(slice.net_per_game)} per game over ${plural(slice.games_counted, 'game')}. `
            : 'No game could be traded. '}
        {count(all.orders ?? 0)} orders posted, {count(all.filled_orders ?? 0)}{' '}
        filled, {size(all.filled)} contracts.
      </p>
    </div>
  );
}

function Games({ slice }: { slice: Slice }) {
  const { games, query } = useReportView();
  const navigate = useNavigate();
  const rows = unpack(slice.columns, slice.games)
    .filter((r) => r.eligible)
    .map((r) => {
      const game = games.get(String(r.game))!;
      return {
        key: game.key,
        label: game.label,
        net: r.net as string | null,
        known: String(r.conditional),
      };
    });
  if (!rows.length) return <p className="mk-quiet">No game could be traded.</p>;
  return (
    <GameColumns
      games={rows}
      open={(key) =>
        navigate(`/maker/games/${key}${withSide(query, slice.direction)}`)
      }
    />
  );
}

function Unhedged({ slice }: { slice: Slice }) {
  const { setView } = useReportView();
  if (!slice.unhedged)
    return (
      <p className="mk-quiet">
        Only recorded at {cellName(BASE_CELL)}.{' '}
        <button
          type="button"
          className="mk-link"
          onClick={() => setView({ cell: BASE_CELL })}
        >
          Show that delay
        </button>
      </p>
    );
  return (
    <Bars
      signed
      rows={[
        {
          key: 'hedged',
          name: 'Hedged',
          value: plot(slice.totals.event.conditional),
          text: known(slice.totals.event),
        },
        {
          key: 'unhedged',
          name: 'Not hedged, worst case',
          value: plot(slice.unhedged.conditional),
          text: known(slice.unhedged),
        },
      ]}
    />
  );
}
