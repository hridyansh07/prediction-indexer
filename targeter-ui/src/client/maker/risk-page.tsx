import { Link } from 'react-router-dom';
import { LimitStrip, Meter } from './charts';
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
  clock,
  count,
  isNegative,
  isZero,
  money,
  plot,
  share,
  signedMoney,
  size,
  unpack,
  type Slice,
} from './report-format';
import { noticeName, venueName, voidName } from './labels';

export function RiskPage() {
  return (
    <>
      <PageTitle title="Risk and data">
        How close each game came to its limits, what happens if a game is
        voided, and how far the recordings can be trusted.
      </PageTitle>
      <ViewBar />
      <BothSides rows={6}>
        {(slice) => (
          <>
            <Caveats slice={slice} />
            <Section title="Can the data be trusted?">
              <Quality slice={slice} />
            </Section>
            <Section
              title="Worst possible loss in each game"
              note="At its worst moment, had every open order filled and the game then ended the worst way. One dot per game. The line is the hard limit."
            >
              <Loss slice={slice} />
            </Section>
            <Section title="Highest use of each limit">
              <Peaks slice={slice} />
            </Section>
            <Section title="Stops and broken limits">
              <Notices slice={slice} />
            </Section>
            <Section
              title="If games were voided"
              note="The total if every game settled this way on each venue. The small figure is the biggest change in a single game. A refund on one side only leaves the other side exposed."
            >
              <Voids slice={slice} />
            </Section>
          </>
        )}
      </BothSides>
    </>
  );
}

function useGameLink(slice: Slice) {
  const { games, query } = useReportView();
  return (id: string) => {
    const game = games.get(id);
    return game ? (
      <Link to={`/maker/games/${game.key}${withSide(query, slice.direction)}`}>
        {game.label}
      </Link>
    ) : (
      id
    );
  };
}

function Quality({ slice }: { slice: Slice }) {
  const link = useGameLink(slice);
  const q = slice.quality;
  const all = slice.totals.event;
  const rows: { name: string; note: string; value: string; bad?: boolean }[] = [
    {
      name: 'Trades matched to the order book',
      note: `${size(q.linked)} of ${size(q.prints)} contracts traded, in ${count(q.markets_with_prints)} markets. A match shows which trades would have reached our order.`,
      value: share(q.linked_share),
    },
    {
      name: 'Poorly matched markets',
      note: 'Too few of their trades fit the order book, so fills there are less certain.',
      value: count(q.markets_below.length),
      bad: q.markets_below.length > 0,
    },
    {
      name: 'Fills assumed during gaps',
      note: 'If the price passed ours while the recording was broken off, the model assumes the whole order filled.',
      value: share(q.imputed_share),
    },
    {
      name: 'Possible fills we could not see',
      note: 'Volume that may have reached us, but could not be placed. Compared with contracts filled.',
      value: share(q.missed_share),
    },
    {
      name: 'Fills with a model warning',
      note: 'Our order was large next to the market, so the real market might have reacted.',
      value: share(q.flagged_share),
    },
    {
      name: 'Games with unknown exposure',
      note: 'A hedge result was hidden by a gap, so the position is not known.',
      value: count(q.unknown_games.length),
      bad: q.unknown_games.length > 0,
    },
    {
      name: 'Recording restarts',
      note: 'Each one cancels our orders and starts the queue again.',
      value: count(all.restarts ?? 0),
    },
  ];
  return (
    <>
      <dl className="mk-quality">
        {rows.map((r) => (
          <div key={r.name} className={r.bad ? 'bad' : ''}>
            <dt>
              {r.name}
              <small>{r.note}</small>
            </dt>
            <dd>{r.value}</dd>
          </div>
        ))}
      </dl>
      {q.markets_below.length > 0 && (
        <details className="mk-details">
          <summary>List the poorly matched markets</summary>
          <ul>
            {q.markets_below.map((m) => (
              <li key={m.game + m.market}>
                {link(m.game)}, {m.market.split(':')[1]}:{' '}
                {share(m.linked_share)} matched
              </li>
            ))}
          </ul>
        </details>
      )}
    </>
  );
}

function Loss({ slice }: { slice: Slice }) {
  const { games, index } = useReportView();
  const rows = unpack(slice.columns, slice.games).map((r) => ({
    key: String(r.game),
    label: games.get(String(r.game))?.label ?? String(r.game),
    value: String(r.peak_stress),
  }));
  return <LimitStrip games={rows} limit={index.limits.loss} />;
}

function Peaks({ slice }: { slice: Slice }) {
  const { index } = useReportView();
  const link = useGameLink(slice);
  const rows = [
    {
      key: 'loss',
      name: 'Worst loss on positions held',
      limit: index.limits.loss,
    },
    {
      key: 'stress',
      name: 'Worst loss with open orders filled too',
      limit: index.limits.loss,
    },
    {
      key: 'capital_kalshi',
      name: `Cash tied up on ${venueName('kalshi')}`,
      limit: index.limits.venue_capital,
    },
    {
      key: 'capital_polymarket',
      name: `Cash tied up on ${venueName('polymarket')}`,
      limit: index.limits.venue_capital,
    },
  ];
  return (
    <ul className="mk-support">
      {rows.map((r) => {
        const peak = slice.risk.peaks[r.key];
        if (!peak) return null;
        const over = plot(peak.value) > plot(r.limit);
        return (
          <li key={r.key}>
            <span>
              {r.name}
              {!isZero(peak.value) && <small>{link(peak.game)}</small>}
            </span>
            <strong>
              {money(peak.value)}
              <small> limit {money(r.limit)}</small>
            </strong>
            <Meter
              value={plot(peak.value)}
              limit={plot(r.limit)}
              bad={over}
              label={`${r.name}: ${money(peak.value)} of ${money(r.limit)}`}
            />
          </li>
        );
      })}
    </ul>
  );
}

function Notices({ slice }: { slice: Slice }) {
  const link = useGameLink(slice);
  if (!slice.notices.length)
    return (
      <p className="mk-quiet">No game stopped early and no limit was broken.</p>
    );
  const rows = [...slice.notices].sort((a, b) =>
    a.kind === b.kind
      ? a.game < b.game
        ? -1
        : 1
      : a.kind === 'breach'
        ? -1
        : 1,
  );
  const item = (n: (typeof rows)[number], i: number) => (
    <li key={i} className={n.kind}>
      <b>{noticeName(n.kind, n.reason)}</b>
      <span>
        {link(n.game)} at {clock(n.at)}
      </span>
    </li>
  );
  return (
    <>
      <ul className="mk-notices">{rows.slice(0, 5).map(item)}</ul>
      {rows.length > 5 && (
        <details className="mk-details">
          <summary>{count(rows.length - 5)} more</summary>
          <ul className="mk-notices">{rows.slice(5).map(item)}</ul>
        </details>
      )}
    </>
  );
}

const ENDS = ['normal', 'refund', 'half'];

function Voids({ slice }: { slice: Slice }) {
  if (!slice.risk.voids.length)
    return <p className="mk-quiet">No game could be traded.</p>;
  const find = (k: string, p: string) =>
    slice.risk.voids.find((v) => v.kalshi === k && v.polymarket === p);
  return (
    <table className="mk-voids">
      <thead>
        <tr>
          <th scope="col">Kalshi down, Polymarket across</th>
          {ENDS.map((p) => (
            <th scope="col" key={p}>
              {voidName(p)}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {ENDS.map((k) => (
          <tr key={k}>
            <th scope="row">{voidName(k)}</th>
            {ENDS.map((p) => {
              const v = find(k, p);
              if (!v) return <td key={p}>None</td>;
              return (
                <td key={p} className={isNegative(v.total) ? 'neg' : ''}>
                  {money(v.total)}
                  <small>
                    {k === 'normal' && p === 'normal'
                      ? 'as it stands'
                      : signedMoney(v.worst_change)}
                  </small>
                </td>
              );
            })}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
