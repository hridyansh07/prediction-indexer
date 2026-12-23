import { Bars, Cascade, type BarRow } from './charts';
import {
  BothSides,
  Caveats,
  PageTitle,
  Section,
  useReportView,
  ViewBar,
} from './layout';
import { Refusals } from './hedging-page';
import {
  count,
  duration,
  exact,
  FAMILIES,
  isZero,
  plot,
  plural,
  rate,
  seconds,
  signedCents,
  size,
  type Edge,
  type MoveRow,
  type QuotingRow,
  type Slice,
} from './report-format';
import {
  endingName,
  familyName,
  missingName,
  quoteReasonName,
  VENUES,
} from './labels';

export function OrdersPage() {
  return (
    <>
      <PageTitle title="Orders">
        How our posted orders did before any hedge: the edge they started with,
        how often they filled, and where prices went next.
      </PageTitle>
      <ViewBar />
      <BothSides rows={6}>
        {(slice) => (
          <>
            <Caveats slice={slice} />
            <Section
              title="Edge from posting to fill"
              note="Cents per contract against the best hedge price, before fees. Covers every fill, hedged or not."
            >
              <EdgeSteps edge={slice.edge} />
            </Section>
            <Section
              title="Prices after a fill"
              note="Average move since the fill. Below zero is against us: the price to sell back fell, or the price to hedge rose."
            >
              <Moves slice={slice} />
            </Section>
            <Section
              title="Fills per hour of waiting"
              note="Orders that took a fill, for each hour an order waited in the book. Two orders waiting at once count twice."
            >
              <Rates rows={slice.quoting} />
            </Section>
            <Section title="Why orders ended">
              <OrderEndings row={slice.quoting.event} />
            </Section>
            <Section
              title="Why quotes were not posted"
              note="How often each check said no to a new quote. The strategy checks many times a second, so these count checks, not orders."
            >
              <Refusals blocks={slice.quote_blocks} name={quoteReasonName} />
            </Section>
          </>
        )}
      </BothSides>
    </>
  );
}

function EdgeSteps({ edge }: { edge: Edge }) {
  const { quoted, waiting, at_fill } = edge;
  if (
    quoted.average === null ||
    waiting.average === null ||
    at_fill.average === null
  )
    return (
      <p className="mk-quiet">
        {edge.missing
          ? 'No fill had a readable hedge price.'
          : 'Nothing was filled.'}
      </p>
    );
  const title = (total: string) =>
    `$${exact(total)} over ${size(edge.contracts)} contracts`;
  return (
    <>
      <Cascade
        unit="Cents per contract"
        lines={[
          {
            key: 'quoted',
            name: 'When posted',
            note: 'One dollar, less our price and the hedge price the order was posted against.',
            value: quoted.average,
            text: signedCents(quoted.average),
            title: title(quoted.total),
          },
          {
            key: 'waiting',
            name: 'While waiting',
            note: 'How far the hedge price moved before the fill. Below zero it got more expensive.',
            value: waiting.average,
            text: signedCents(waiting.average),
            title: title(waiting.total),
          },
        ]}
        total={{
          name: 'When filled',
          value: at_fill.average,
          text: signedCents(at_fill.average),
          title: title(at_fill.total),
        }}
      />
      <p className="mk-note mk-after">
        {plural(edge.fills, 'fill')}, {size(edge.contracts)} contracts.
        {edge.missing > 0 &&
          ` Left out: ${plural(edge.missing, 'fill')} without a readable hedge price.`}
      </p>
    </>
  );
}

function Moves({ slice }: { slice: Slice }) {
  const { index } = useReportView();
  const { moves } = slice;
  const { maker, hedge } = VENUES[slice.direction];
  if (!moves.some((m) => m.fills || m.missing))
    return <p className="mk-quiet">Nothing was filled.</p>;
  const thin = moves.filter((m) => m.thin);
  const range = (values: number[]) => {
    const [least, most] = [Math.min(...values), Math.max(...values)];
    return least === most ? count(least) : `${count(least)} to ${count(most)}`;
  };
  const games =
    index.minimums[
      slice.path === 'P' ? 'active_games_pessimistic' : 'active_games'
    ];
  const heading = (side: MoveRow['side']) =>
    side === 'maker'
      ? `${maker}, price to sell back`
      : `${hedge}, price to hedge`;
  const missing = moves.filter((m) => m.missing > 0);
  const row = (m: MoveRow, i: number): BarRow => ({
    key: m.side + m.after_s,
    heading:
      i === 0 || moves[i - 1].side !== m.side ? heading(m.side) : undefined,
    name: (
      <>
        {seconds(m.after_s)} later
        <small>
          {plural(m.fills, 'fill')}, {count(m.missing)} missing
        </small>
      </>
    ),
    value: plot(m.average),
    text: m.average === null ? 'None' : signedCents(m.average),
    note:
      m.average === null
        ? undefined
        : `$${exact(m.total)} over ${size(m.contracts)} contracts from ${plural(m.orders, 'order')} in ${plural(m.games, 'game')}`,
  });
  return (
    <>
      {thin.length > 0 && (
        <ul className="mk-caveats">
          <li>
            <b>Too few fills to trust these averages.</b>{' '}
            {thin.length < moves.length
              ? `${thin.length} of ${moves.length} rest on `
              : 'They rest on '}
            {range(thin.map((m) => m.orders))} filled orders in{' '}
            {range(thin.map((m) => m.games))} games. The study asks for{' '}
            {count(index.minimums.filled_orders)} in {count(games)}.
          </li>
        </ul>
      )}
      <Bars signed rows={moves.map(row)} />
      {missing.length > 0 && (
        <details className="mk-details">
          <summary>Why readings are missing</summary>
          <ul>
            {missing.map((m) => (
              <li key={m.side + m.after_s}>
                {m.side === 'maker' ? maker : hedge}, {seconds(m.after_s)}:{' '}
                {Object.entries(m.missing_reasons)
                  .map(([reason, n]) => `${count(n)} ${missingName(reason)}`)
                  .join(', ')}
              </li>
            ))}
          </ul>
        </details>
      )}
    </>
  );
}

function Rates({ rows }: { rows: Slice['quoting'] }) {
  if (isZero(rows.event.rested_s))
    return <p className="mk-quiet">No order reached the book.</p>;
  return (
    <Bars
      rows={([...FAMILIES, 'event'] as const).map((f) => ({
        key: f,
        name: (
          <>
            {f === 'event' ? 'All markets' : familyName(f)}
            <small>
              {count(rows[f].filled_orders)} filled, waited{' '}
              {duration(rows[f].rested_s)}
            </small>
          </>
        ),
        value: plot(rows[f].per_hour),
        text: rate(rows[f].per_hour),
      }))}
    />
  );
}

/** Every posted order once, by what took it out of the book. */
export function OrderEndings({ row }: { row: QuotingRow }) {
  const { filled, ...others } = row.endings;
  const rest = Object.entries(others)
    .flatMap(([how, reasons]) =>
      Object.entries(reasons).map(([reason, n]) => ({
        key: `${how}:${reason}`,
        name: endingName(how, reason),
        n,
      })),
    )
    .sort((a, b) => b.n - a.n || (a.key < b.key ? -1 : 1));
  if (!row.orders) return <p className="mk-quiet">No order was posted.</p>;
  return (
    <Bars
      rows={[
        { key: 'filled', name: 'Filled completely', n: filled },
        ...rest,
      ].map(({ key, name, n }) => ({
        key,
        name,
        value: n,
        text: count(n),
      }))}
    />
  );
}
