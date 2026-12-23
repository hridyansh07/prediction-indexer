import { Bars, Endings, HedgeTimes } from './charts';
import { BothSides, Caveats, PageTitle, Section, ViewBar } from './layout';
import {
  count,
  isZero,
  plot,
  seconds,
  share,
  size,
  type Slice,
  type StageRow,
} from './report-format';
import { reasonName, stageName, stageNote } from './labels';

export function HedgingPage() {
  return (
    <>
      <PageTitle title="Hedging">
        A fill only makes money if the other venue still offers the price we
        counted on. This page follows each contract from posted order to hedge.
      </PageTitle>
      <ViewBar />
      <BothSides rows={6}>
        {(slice) => (
          <>
            <Caveats slice={slice} />
            <Funnel slice={slice} />
            <Section title="How filled contracts ended">
              {isZero(slice.totals.event.filled) ? (
                <p className="mk-quiet">
                  Nothing was filled, so nothing needed a hedge.
                </p>
              ) : (
                <Endings figures={slice.totals.event} shares={slice.shares} />
              )}
            </Section>
            <Section
              title="Tries to hedge"
              note="Each stage only starts when the one before it left contracts open."
            >
              <Stages rows={slice.stages} />
            </Section>
            <Section
              title="Time to hedge"
              note={
                slice.hedge_time.median_s === null
                  ? undefined
                  : `Half of all contracts were hedged or sold back within ${seconds(slice.hedge_time.median_s)}, and 95% within ${seconds(slice.hedge_time.p95_s)}.`
              }
            >
              {isZero(slice.hedge_time.resolved) ? (
                <p className="mk-quiet">No contract was hedged or sold back.</p>
              ) : (
                <HedgeTimes data={slice.hedge_time} />
              )}
            </Section>
            <Section
              title="Why hedges were held back"
              note="How often each check said no to a hedge or to selling back. Each fill can be checked many times. Quotes that were not posted are on the Orders page."
            >
              <Refusals blocks={slice.hedge_blocks} />
            </Section>
          </>
        )}
      </BothSides>
    </>
  );
}

function Funnel({ slice }: { slice: Slice }) {
  const all = slice.totals.event;
  return (
    <ol className="mk-funnel">
      <li>
        <strong>{count(all.orders ?? 0)}</strong> orders posted
      </li>
      <li>
        <strong>{count(all.filled_orders ?? 0)}</strong> took a fill
        <small>{share(slice.shares.orders_filled)} of orders</small>
      </li>
      <li>
        <strong>{size(all.on_time)}</strong> of {size(all.filled)} contracts
        hedged in time
        <small>{share(slice.shares.on_time)} of contracts</small>
      </li>
    </ol>
  );
}

export function Stages({ rows }: { rows: StageRow[] }) {
  if (!rows.some((r) => r.sent || r.refused))
    return <p className="mk-quiet">No hedge was tried.</p>;
  return (
    <div
      className="mk-scroll"
      tabIndex={0}
      role="region"
      aria-label="Tries to hedge"
    >
      <table className="mk-stages">
        <thead>
          <tr>
            <th scope="col">Stage</th>
            <th scope="col">Sent</th>
            <th scope="col">Asked for</th>
            <th scope="col">Got</th>
            <th scope="col">Fill rate</th>
          </tr>
        </thead>
        <tbody>
          {rows
            .filter((r) => r.sent || r.refused)
            .map((r) => (
              <tr key={r.stage + r.side}>
                <th scope="row">
                  {stageName(r.stage)}
                  {r.stage === 'final' &&
                    (r.side === 'buy' ? ', hedge' : ', sell back')}
                  <small>{explain(r)}</small>
                </th>
                <td>{count(r.sent)}</td>
                <td>{size(r.requested)}</td>
                <td>{size(r.filled)}</td>
                <td>{r.fill_rate === null ? 'None' : share(r.fill_rate)}</td>
              </tr>
            ))}
        </tbody>
      </table>
    </div>
  );
}

const explain = (r: StageRow) => {
  const refused = Object.entries(r.refusals).map(
    ([reason, n]) =>
      `${count(n)} not sent: ${reasonName(reason).toLowerCase()}`,
  );
  return [stageNote(r.stage), ...refused.map((t) => `${t}.`)].join(' ');
};

export function Refusals({
  blocks,
  name = reasonName,
}: {
  blocks: Record<string, number>;
  name?: (reason: string) => string;
}) {
  const rows = Object.entries(blocks).sort(
    (a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1),
  );
  if (!rows.length) return <p className="mk-quiet">No check said no.</p>;
  return (
    <Bars
      rows={rows.map(([reason, n]) => ({
        key: reason,
        name: name(reason),
        value: plot(String(n)),
        text: count(n),
      }))}
    />
  );
}
