import { Fragment } from 'react';
import { RangePlot, Meter } from './charts';
import { Loading, PageTitle, Problem, Section, useReportView } from './layout';
import { useDecision } from './report-data';
import {
  count,
  DIRECTIONS,
  gateLimit,
  gateValue,
  isNegative,
  money,
  plot,
  plural,
  type BlockSummary,
  type Bound,
  type Direction,
  type DirectionDecision,
  type Effect,
  type Gate,
  type VerdictSummary,
} from './report-format';
import {
  blockName,
  blockNote,
  boundName,
  cellName,
  effectName,
  ruleName,
  sportName,
  VENUES,
  verdictName,
} from './labels';

// The evaluator checks these in order and stops at the first that fails.
const STATIONS: { name: string; effects: Effect[] }[] = [
  { name: 'Hard limits', effects: ['breach'] },
  { name: 'Evidence', effects: ['evidence'] },
  { name: 'Timing and profit', effects: ['timing', 'performance'] },
];

function Track({
  direction,
  result,
  open,
}: {
  direction: Direction;
  result: VerdictSummary | null;
  open: (() => void) | null;
}) {
  const { maker, hedge } = VENUES[direction];
  const stop = !result
    ? -1
    : result.stopped_by === null
      ? STATIONS.length
      : STATIONS.findIndex((s) => s.effects.includes(result.stopped_by!));
  const tests = (i: number) =>
    STATIONS[i].effects.reduce((n, e) => n + (result?.failed[e] ?? 0), 0);
  const Tag = open ? 'button' : 'div';
  return (
    <Tag
      className={`mk-track-row ${result?.verdict ?? 'none'}`}
      {...(open ? { type: 'button' as const, onClick: open } : {})}
    >
      <span className="mk-track-name">
        Post on {maker}
        <small>hedge on {hedge}</small>
      </span>
      <ol>
        {STATIONS.map((station, i) => {
          const state = !result
            ? 'none'
            : i < stop
              ? 'passed'
              : i === stop
                ? 'stopped'
                : 'beyond';
          const failed = result ? tests(i) : 0;
          return (
            <li key={station.name} className={state}>
              <i aria-hidden="true">
                {state === 'passed' ? '✓' : state === 'stopped' ? '✕' : ''}
              </i>
              <b>{station.name}</b>
              <small>
                {!result
                  ? 'Not checked'
                  : state === 'passed'
                    ? 'Passed'
                    : failed
                      ? `${failed} ${failed === 1 ? 'test' : 'tests'} ${state === 'beyond' ? 'also ' : ''}failed`
                      : 'Not reached'}
              </small>
            </li>
          );
        })}
      </ol>
      <strong className="mk-verdict">
        {result ? verdictName[result.verdict] : 'Not evaluated'}
      </strong>
    </Tag>
  );
}

function BlockVerdicts({ block }: { block: BlockSummary }) {
  const { view, setView } = useReportView();
  const why = !block.games_shown
    ? 'This report holds none of these games.'
    : `This report holds ${count(block.games_shown)} of ${plural(block.games_in_block, 'game')}, without a run of the evaluator. No conclusion follows from it.`;
  return (
    <section className="mk-verdicts" aria-label={blockName[block.block]}>
      <header>
        <h2>{blockName[block.block]}</h2>
        <p>
          {block.evaluated
            ? `${blockNote[block.block]} ${count(block.games_eligible)} of ${plural(block.games_shown, 'game')} could be traded.`
            : why}
        </p>
      </header>
      {DIRECTIONS.map((d) => (
        <Track
          key={d}
          direction={d}
          result={block.verdicts?.[d] ?? null}
          open={
            block.evaluated
              ? () => {
                  setView({ block: block.block, direction: d });
                  document.getElementById('why')?.scrollIntoView({
                    behavior: matchMedia('(prefers-reduced-motion: reduce)')
                      .matches
                      ? 'auto'
                      : 'smooth',
                  });
                }
              : null
          }
        />
      ))}
      {block.evaluated && view.block === block.block && (
        <span className="sr-only">Details below are for these games.</span>
      )}
    </section>
  );
}

export function DecisionPage() {
  const { index, view, setView, block } = useReportView();
  const decision = useDecision(block.evaluated ? view.block : null);
  return (
    <>
      <PageTitle title="Decision">
        The strategy posts ten contracts at the best bid on one venue and hedges
        each fill on the other. It has to pass three checks in order, and the
        first failure decides. Fills are modelled from recorded order books. No
        order was ever sent.
      </PageTitle>
      <div className="mk-hero">
        {index.blocks.map((b) => (
          <BlockVerdicts key={b.block} block={b} />
        ))}
      </div>
      {block.evaluated && (
        <div id="why" className="mk-why">
          <div
            className="mk-tabs"
            role="group"
            aria-label="Which verdict to explain"
          >
            {index.blocks
              .filter((b) => b.evaluated)
              .flatMap((b) =>
                DIRECTIONS.map((d) => (
                  <button
                    type="button"
                    key={b.block + d}
                    aria-pressed={
                      view.block === b.block && view.direction === d
                    }
                    onClick={() => setView({ block: b.block, direction: d })}
                  >
                    {blockName[b.block].replace(' games', '')}, post on{' '}
                    {VENUES[d].maker}
                  </button>
                )),
              )}
          </div>
          {decision.isError ? (
            <Problem error={decision.error} />
          ) : !decision.data ? (
            <Loading what="the evaluation" />
          ) : (
            <div className={decision.isPlaceholderData ? 'mk-stale' : ''}>
              <Why
                data={decision.data.directions[view.direction]}
                eligible={decision.data.eligible_games}
              />
            </div>
          )}
        </div>
      )}
    </>
  );
}

const where = (g: Gate) =>
  g.cell
    ? `${cellName(g.cell)}, ${boundName[g.path!].toLowerCase()} fills`
    : 'across all games';

/** Every tested combination failed with the same value, so one line says it all. */
const sameEverywhere = (gates: Gate[], failed: Gate[]) =>
  failed.length > 1 &&
  failed.length === gates.filter((g) => g.rule === failed[0].rule).length &&
  failed.every((g) => g.value === failed[0].value);

function Why({
  data,
  eligible,
}: {
  data: DirectionDecision;
  eligible: number;
}) {
  const decided = data.gates.filter((g) => g.decided);
  const groups = [...new Set(decided.map((g) => g.rule))];
  return (
    <>
      <Section
        title={
          data.verdict === 'go'
            ? 'Every test passed'
            : `What led to “${verdictName[data.verdict].toLowerCase()}”`
        }
        note={
          data.verdict === 'go'
            ? 'This supports more research, on a different weekend. It does not permit live trading.'
            : data.verdict === 'insufficient'
              ? `The data cannot support an answer yet.${
                  data.failed.timing || data.failed.performance
                    ? ' Some timing or profit tests failed too, but they do not decide until the evidence is complete.'
                    : ''
                }`
              : undefined
        }
      >
        {decided.length > 0 && (
          <ul className="mk-reasons">
            {groups.map((rule) => {
              const rows = decided.filter((g) => g.rule === rule);
              return (
                <li key={rule}>
                  <b>{ruleName(rule)}</b>
                  <span>needs {gateLimit(rows[0])}</span>
                  <ul>
                    {sameEverywhere(data.gates, rows) ? (
                      <li>
                        <strong>{gateValue(rows[0], rows[0].value)}</strong> in
                        all {rows.length} combinations tested
                      </li>
                    ) : (
                      rows.map((g) => (
                        <li key={`${g.cell}${g.path}`}>
                          <strong>{gateValue(g, g.value)}</strong> {where(g)}
                        </li>
                      ))
                    )}
                  </ul>
                </li>
              );
            })}
          </ul>
        )}
      </Section>
      <div className="mk-pair">
        <Section
          title="Net result per game"
          note={`The dot is the average over ${plural(eligible, 'game')}, idle ones counted as zero. The line is its 90% range, from redrawing the games 10,000 times.${data.scenario === 'mixed' ? ' Each game uses the fee its dated evidence shows.' : ''}`}
        >
          <RangePlot rows={data.performance} />
        </Section>
        <Section
          title="Is the sample big enough?"
          note="Neutral fills at 100 / 100 ms. The mark is the minimum set before any result was seen."
        >
          <Support gates={data.gates} />
        </Section>
      </div>
      <Section
        title="Every test"
        note="Red marks a failed test. Only these six combinations count; the others are for information."
      >
        <GateTable gates={data.gates} />
      </Section>
      <Section
        title="Does one group carry the result?"
        note="The total for neutral fills at 100 / 100 ms after leaving one group out. This does not affect the verdict."
      >
        <LeaveOneOut data={data} />
      </Section>
    </>
  );
}

function Support({ gates }: { gates: Gate[] }) {
  const find = (rule: string) =>
    gates.find(
      (g) =>
        g.rule === rule &&
        (g.cell === null || (g.cell === '100-100' && g.path === 'N')),
    );
  return (
    <ul className="mk-support">
      {['eligible_games', 'active_games', 'filled_orders', 'filled_units'].map(
        (rule) => {
          const g = find(rule);
          if (!g) return null;
          return (
            <li key={rule}>
              <span>{ruleName(rule)}</span>
              <strong>
                {gateValue({ ...g, unit: 'count' }, g.value)}
                <small> {gateLimit({ ...g, unit: 'count' })}</small>
              </strong>
              <Meter
                value={plot(g.value)}
                limit={plot(g.limit)}
                floor
                bad={!g.passed}
                label={`${ruleName(rule)}: ${g.value}, needs at least ${g.limit}`}
              />
            </li>
          );
        },
      )}
    </ul>
  );
}

const COLUMNS: { cell: string; path: Bound }[] = [
  { cell: '100-100', path: 'P' },
  { cell: '100-100', path: 'N' },
  { cell: '100-100', path: 'O' },
  { cell: '250-100', path: 'N' },
  { cell: '100-250', path: 'N' },
  { cell: '250-250', path: 'N' },
];
const EFFECTS: Effect[] = ['breach', 'evidence', 'timing', 'performance'];

function GateTable({ gates }: { gates: Gate[] }) {
  const value = (g: Gate) => (
    <>
      {!g.passed && (
        <i aria-hidden="true" className="mk-cross-mark">
          ✕
        </i>
      )}
      {!g.passed && <span className="sr-only">Failed: </span>}
      {g.unit === 'breaches'
        ? g.passed
          ? 'None'
          : 'Broken'
        : g.unit === 'size'
          ? count(g.value ?? 0)
          : g.unit === 'games'
            ? count(g.value ?? 0)
            : g.value === null && g.rule === 'concentration'
              ? 'Not meaningful'
              : gateValue(g, g.value)}
    </>
  );
  const tone = (g: Gate) =>
    g.passed ? '' : g.decided ? 'failed decided' : 'failed';
  return (
    <div
      className="mk-scroll"
      tabIndex={0}
      role="region"
      aria-label="Every test"
    >
      <table className="mk-gates">
        <thead>
          <tr>
            <th scope="col">Test</th>
            <th scope="col">Needs</th>
            {COLUMNS.map((c) => (
              <th scope="col" key={c.cell + c.path}>
                {cellName(c.cell)}
                <small>{boundName[c.path]}</small>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {EFFECTS.map((effect) => {
            const mine = gates.filter((g) => g.effect === effect);
            return (
              <Fragment key={effect}>
                <tr className="mk-group">
                  <th colSpan={8} scope="colgroup">
                    {effectName[effect]}
                  </th>
                </tr>
                {[...new Set(mine.map((g) => g.rule))].map((rule) => {
                  const rows = mine.filter((g) => g.rule === rule);
                  const whole = rows.find((g) => g.cell === null);
                  return (
                    <tr key={rule}>
                      <th scope="row">{ruleName(rule)}</th>
                      <td className="mk-needs">{needs(rows)}</td>
                      {whole ? (
                        <td colSpan={6} className={`whole ${tone(whole)}`}>
                          {value(whole)}
                          <small> across all games</small>
                        </td>
                      ) : (
                        COLUMNS.map((c) => {
                          const g = rows.find(
                            (r) => r.cell === c.cell && r.path === c.path,
                          );
                          return g ? (
                            <td key={c.cell + c.path} className={tone(g)}>
                              {value(g)}
                            </td>
                          ) : (
                            <td key={c.cell + c.path} className="none">
                              <span className="sr-only">Not tested</span>
                            </td>
                          );
                        })
                      )}
                    </tr>
                  );
                })}
              </Fragment>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

/** One requirement, or each one by fill assumption when they differ. */
function needs(rows: Gate[]): string {
  const text = (g: Gate) =>
    gateLimit({ ...g, unit: g.unit === 'size' ? 'count' : g.unit });
  const known = new Map<string, Gate>();
  for (const g of rows) if (!known.has(text(g))) known.set(text(g), g);
  if (known.size === 1) return text(rows[0]);
  return [...known]
    .map(([limit, g]) => `${limit} (${boundName[g.path!].toLowerCase()})`)
    .join(', ');
}

function LeaveOneOut({ data }: { data: DirectionDecision }) {
  const hour = (value: string) =>
    `${value.slice(5, 10)} ${value.slice(11)}:00 UTC`;
  const list = (
    title: string,
    rows: { left_out: string; total: string | null }[],
    name: (v: string) => string,
  ) => (
    <table className="mk-plain">
      <thead>
        <tr>
          <th scope="col">{title}</th>
          <th scope="col">Total without it</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.left_out}>
            <th scope="row">{name(r.left_out)}</th>
            <td className={isNegative(r.total) ? 'mk-num neg' : 'mk-num'}>
              {money(r.total)}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
  return (
    <div className="mk-pair even">
      {list('Sport left out', data.leave_one_out.sport, sportName)}
      {list('Start hour left out', data.leave_one_out.start_hour, hour)}
    </div>
  );
}
