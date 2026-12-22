import { useMemo } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import {
  Bridge,
  CapitalSteps,
  Endings,
  Matrix,
  orderResult,
  OrderSteps,
  OrderTimeline,
} from './charts';
import { day } from './games-page';
import { Refusals, Stages } from './hedging-page';
import {
  Loading,
  PageTitle,
  Problem,
  Section,
  useReportView,
  ViewBar,
} from './layout';
import { useGame, useRun } from './report-data';
import {
  cents,
  clock,
  count,
  decimals,
  DIRECTIONS,
  exact,
  isNegative,
  isZero,
  money,
  plot,
  plural,
  ReportError,
  seconds,
  share,
  signedMoney,
  size,
  unpack,
  type GameDocument,
  type MarketRow,
  type OrderStory,
  type RunPath,
} from './report-format';
import {
  blockName,
  boundName,
  excludedName,
  familyName,
  FEE_KEYS,
  flagName,
  MONEY_LINES,
  noticeName,
  reasonName,
  sportName,
  stageName,
  statusName,
  venueName,
  VENUES,
} from './labels';

export function GamePage() {
  const { key = '' } = useParams();
  const { index, view, query } = useReportView();
  const listed = index.games.find((g) => g.key === key);
  const game = useGame(listed ? key : '');
  const run = useRun(key, view);
  const back = (
    <Link className="mk-back" to={`/maker/games${query}`}>
      All games
    </Link>
  );
  if (!listed)
    return (
      <>
        {back}
        <Problem
          error={
            new ReportError(
              'This report has no game at this address. It may come from another export.',
            )
          }
        />
      </>
    );
  if (game.isError) return <Problem error={game.error} />;
  if (!game.data || game.data.key !== key) return <Loading what="the game" />;
  const { maker, hedge } = VENUES[view.direction];
  return (
    <>
      {back}
      <PageTitle title={listed.label}>
        {sportName(listed.sport)}, starts {day(listed.start)}. One of the{' '}
        {blockName[listed.block].toLowerCase()}. Shown here: post on {maker},
        hedge on {hedge}. All fills are modelled.
      </PageTitle>
      <ViewBar side block={false} />
      {run.isError ? (
        <Problem error={run.error} />
      ) : !run.data || run.data.game !== game.data.id ? (
        <Loading what="the run" />
      ) : (
        <div className={run.isPlaceholderData ? 'mk-stale' : ''}>
          <Run path={run.data.paths[view.path]} game={game.data} />
        </div>
      )}
      <Views game={game.data} />
      <Markets game={game.data} />
    </>
  );
}

function Run({ path, game }: { path: RunPath; game: GameDocument }) {
  const { index, view } = useReportView();
  const [params, setParams] = useSearchParams();
  const all = path.summary;
  const chosen =
    path.orders.find((o) => String(o.number + 1) === params.get('order')) ??
    path.orders[0];
  const choose = (number: number) =>
    setParams(
      (now) => {
        const next = new URLSearchParams(now);
        next.set('order', String(number + 1));
        return next;
      },
      { replace: true, preventScrollReset: true },
    );
  const breach = path.notices.find((n) => n.kind === 'breach');
  const length = game.window?.seconds ?? '0';
  return (
    <>
      {(path.incomplete || breach || !game.eligible) && (
        <ul className="mk-caveats">
          {!game.eligible && (
            <li>
              <b>This game does not count.</b> It has no pair of matching
              markets that could be traded.
            </li>
          )}
          {path.incomplete && (
            <li className="serious">
              <b>The result is unknown.</b> The recording broke off while an
              order was open. The figures below cover the known part only.
            </li>
          )}
          {breach && (
            <li className="serious">
              <b>{noticeName('breach', breach.reason)}</b> at {clock(breach.at)}
              .
            </li>
          )}
        </ul>
      )}
      <div className="mk-pair">
        <div>
          <div className="mk-headline">
            <p
              className={`mk-figure ${all.net === null ? '' : isNegative(all.conditional) ? 'neg' : isZero(all.conditional) ? '' : 'pos'}`}
            >
              {all.net === null ? 'Unknown' : signedMoney(all.net)}
            </p>
            <p>
              {boundName[view.path]} fills.{' '}
              {plural(Number(all.orders), 'order')} posted,{' '}
              {count(all.filled_orders ?? 0)} filled, {size(all.filled)}{' '}
              contracts.
            </p>
          </div>
          <Bridge figures={all} />
        </div>
        <Section title="How filled contracts ended">
          {isZero(all.filled) ? (
            <p className="mk-quiet">Nothing was filled in this run.</p>
          ) : (
            <Endings figures={all} shares={path.shares} />
          )}
        </Section>
      </div>
      <Section
        title="Orders through the game"
        note={
          path.orders.length
            ? 'Each mark is one filled order, at the height of what it made or lost once hedged or sold. Hollow marks were left open. Pick one to see what happened.'
            : undefined
        }
      >
        {path.orders.length === 0 ? (
          <p className="mk-quiet">
            No order was filled, so there is nothing to follow.{' '}
            {Number(all.orders) > 0 &&
              `${plural(Number(all.orders), 'order')} waited in the queue and were cancelled.`}
          </p>
        ) : (
          <>
            <OrderTimeline
              orders={path.orders}
              notices={path.notices}
              length={length}
              selected={chosen?.number ?? null}
              choose={choose}
            />
            {chosen && (
              <Order order={chosen} orders={path.orders} choose={choose} />
            )}
            <OrderTable
              orders={path.orders}
              selected={chosen?.number}
              choose={choose}
            />
          </>
        )}
      </Section>
      <Section
        title="Cash tied up"
        note="Highest amount in use in each short slice of the game, open orders included."
      >
        <div className="mk-pair even">
          {(['kalshi', 'polymarket'] as const).map((v) => (
            <CapitalSteps
              key={v}
              name={venueName(v)}
              values={path.capital[v]}
              seconds={length}
              limit={index.limits.venue_capital}
            />
          ))}
        </div>
      </Section>
      <div className="mk-pair even">
        <Section title="Tries to hedge">
          <Stages rows={path.stages} />
        </Section>
        <Section
          title="Why orders were held back"
          note="These count checks, not orders."
        >
          <Refusals blocks={path.blocks} />
        </Section>
      </div>
    </>
  );
}

function Order({
  order,
  orders,
  choose,
}: {
  order: OrderStory;
  orders: OrderStory[];
  choose: (n: number) => void;
}) {
  const { view } = useReportView();
  const { maker, hedge } = VENUES[view.direction];
  const at = orders.indexOf(order);
  const lines = MONEY_LINES.flatMap((l) => {
    const value = order.money[l.key];
    return value === undefined || isZero(value) ? [] : [{ ...l, value }];
  });
  const places = Math.max(
    2,
    ...lines.map((l) => decimals(l.value)),
    decimals(order.result),
  );
  const flags = [...new Set(order.fills.flatMap((f) => f.flags))];
  return (
    <article className="mk-order-card" aria-label={`Order ${order.number + 1}`}>
      <header>
        <h4>
          {statusName(order.status)}
          {order.status !== 'unknown' && (
            <span className="mk-num">, {signedMoney(order.result)}</span>
          )}
        </h4>
        <div>
          <button
            type="button"
            className="mk-button"
            disabled={at === 0}
            onClick={() => choose(orders[at - 1].number)}
          >
            Previous
          </button>
          <button
            type="button"
            className="mk-button"
            disabled={at === orders.length - 1}
            onClick={() => choose(orders[at + 1].number)}
          >
            Next
          </button>
        </div>
      </header>
      <p>
        Bought {size(order.filled)} of “
        {order.bought ?? order.market.split(':')[1]}” at {cents(order.price)} on{' '}
        {maker}, {clock(order.opened)} into the game.{' '}
        {order.fills[0]?.hedge_ask
          ? `The hedge on ${hedge} was offered at ${cents(order.fills[0].hedge_ask)} at that moment. `
          : 'The hedge price at that moment is not in the output. '}
        {order.took_s !== null && `Done after ${seconds(order.took_s)}.`}
        {!isZero(order.open_cost) &&
          ` ${money(order.open_cost)} stayed at risk.`}
      </p>
      <OrderSteps order={order} />
      {lines.length > 0 && (
        <ul className="mk-order-money">
          {lines.map((l) => (
            <li key={l.key} title={l.note}>
              <span>{l.name}</span>
              <b>
                {exact(FEE_KEYS.has(l.key) ? `-${l.value}` : l.value, places)}
              </b>
            </li>
          ))}
          <li className="sum">
            <span>Result</span>
            <b>{exact(order.result, places)}</b>
          </li>
        </ul>
      )}
      {flags.length > 0 && (
        <p className="mk-note">
          Model notes: {flags.map(flagName).join(', ')}.
        </p>
      )}
      <details className="mk-details">
        <summary>Ledger rows for this order</summary>
        <div
          className="mk-scroll"
          tabIndex={0}
          role="region"
          aria-label="Ledger rows"
        >
          <table className="mk-ledger">
            <thead>
              <tr>
                <th scope="col">Row</th>
                <th scope="col">Time</th>
                <th scope="col">What</th>
                <th scope="col">Contracts</th>
                <th scope="col">Limit</th>
                <th scope="col">Best price</th>
                <th scope="col">Got</th>
                <th scope="col">Fee</th>
              </tr>
            </thead>
            <tbody>
              {order.fills.map((f) => (
                <tr key={`f${f.row}`}>
                  <td>{f.row}</td>
                  <td>{exact(f.at)}</td>
                  <th scope="row">
                    {f.mode === 'imputed'
                      ? 'Our order filled, assumed in a gap'
                      : 'Our order filled'}
                  </th>
                  <td>{exact(f.qty)}</td>
                  <td>{cents(f.price)}</td>
                  <td>{cents(f.hedge_ask)}</td>
                  <td>{exact(f.qty)}</td>
                  <td>{exact(f.fee)}</td>
                </tr>
              ))}
              {order.attempts.map((a) => (
                <tr key={`a${a.id}`}>
                  <td>{a.row}</td>
                  <td>
                    {exact(a.sent)}
                    <small>
                      {a.reason === 'ok'
                        ? `answer ${exact(a.resolved)}`
                        : 'not sent'}
                    </small>
                  </td>
                  <th scope="row">
                    {stageName(a.stage)}: {a.side} “{a.of ?? 'unknown'}”
                    <small>
                      {reasonName(a.reason === 'ok' ? a.outcome : a.reason)}
                    </small>
                  </th>
                  <td>{exact(a.qty)}</td>
                  <td>{cents(a.limit)}</td>
                  <td>{cents(a.best)}</td>
                  <td>
                    {a.filled === null ? 'unknown' : exact(a.filled)}
                    {a.taken.map((t, i) => (
                      <small key={i}>
                        {exact(t.qty)} at {cents(t.price)}
                      </small>
                    ))}
                  </td>
                  <td>{a.taken.map((t) => exact(t.fee)).join(' + ') || '0'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </article>
  );
}

function OrderTable({
  orders,
  selected,
  choose,
}: {
  orders: OrderStory[];
  selected: number | undefined;
  choose: (n: number) => void;
}) {
  return (
    <details className="mk-details">
      <summary>All filled orders as a table</summary>
      <div
        className="mk-scroll"
        tabIndex={0}
        role="region"
        aria-label="All filled orders"
      >
        <table className="mk-ledger">
          <thead>
            <tr>
              <th scope="col">Time</th>
              <th scope="col">Bought</th>
              <th scope="col">Price</th>
              <th scope="col">Contracts</th>
              <th scope="col">Ending</th>
              <th scope="col">Took</th>
              <th scope="col">Result</th>
            </tr>
          </thead>
          <tbody>
            {orders.map((o) => (
              <tr key={o.number} className={o.number === selected ? 'on' : ''}>
                <td>{clock(o.opened)}</td>
                <th scope="row">
                  <button
                    type="button"
                    className="mk-link"
                    onClick={() => choose(o.number)}
                  >
                    {o.bought ?? o.market}
                  </button>
                  <small>{familyName(o.family)}</small>
                </th>
                <td>{cents(o.price)}</td>
                <td>{size(o.filled)}</td>
                <td>{statusName(o.status)}</td>
                <td>
                  {o.took_s === null ? 'never closed' : seconds(o.took_s)}
                </td>
                <td className={isNegative(o.result) ? 'neg' : 'pos'}>
                  {orderResult(o)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}

function Views({ game }: { game: GameDocument }) {
  const { view, setView } = useReportView();
  const rows = useMemo(() => unpack(game.columns, game.runs), [game]);
  const scale = Math.max(
    ...rows.map((r) => Math.abs(plot(String(r.conditional)))),
  );
  return (
    <Section
      title="This game under other assumptions"
      note="Net result for every delay and fill assumption. Pick a cell to see that run."
    >
      <div className="mk-matrix-pair">
        {DIRECTIONS.map((d) => (
          <Matrix
            key={d}
            caption={VENUES[d].short}
            scale={scale}
            selected={view.direction === d ? view : null}
            choose={(cell, path) => setView({ direction: d, cell, path })}
            read={(cell, path) => {
              const r = rows.find(
                (x) =>
                  x.direction === d &&
                  x.scenario === view.scenario &&
                  x.cell === cell &&
                  x.path === path,
              );
              return r
                ? {
                    net: r.net as string | null,
                    known: String(r.conditional),
                    orders: Number(r.filled_orders),
                  }
                : null;
            }}
          />
        ))}
      </div>
    </Section>
  );
}

/** Each bet once, with what traded on both venues. Most traded first. */
function Markets({ game }: { game: GameDocument }) {
  const byId = new Map(game.markets.map((m) => [m.id, m]));
  const bets = game.markets
    .filter((m) => m.venue === 'kalshi' || !m.pair)
    .map((m) => ({ bet: m, pair: m.pair ? byId.get(m.pair) : undefined }));
  const traded = ({ bet, pair }: (typeof bets)[number]) =>
    plot(bet.prints) + plot(pair?.prints);
  bets.sort((a, b) => traded(b) - traded(a) || (a.bet.id < b.bet.id ? -1 : 1));
  const volume = (m: MarketRow | undefined) =>
    !m ? (
      <td className="mk-none">no match</td>
    ) : (
      <td>
        {size(m.prints)}
        <small className={m.below ? 'neg' : ''}>
          {m.linked_share === null
            ? 'no trades'
            : `${share(m.linked_share)} matched`}
        </small>
      </td>
    );
  const table = (rows: typeof bets) => (
    <div
      className="mk-scroll"
      tabIndex={0}
      role="region"
      aria-label="Markets in this game"
    >
      <table className="mk-ledger mk-markets">
        <thead>
          <tr>
            <th scope="col">Market</th>
            <th scope="col">Kalshi volume</th>
            <th scope="col">Polymarket volume</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(({ bet, pair }) => (
            <tr key={bet.id}>
              <th scope="row">
                {bet.outcomes[0] ?? bet.native}
                <small>{familyName(bet.family)}</small>
              </th>
              {volume(bet.venue === 'kalshi' ? bet : undefined)}
              {volume(bet.venue === 'kalshi' ? pair : bet)}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
  return (
    <Section
      title="Markets in this game"
      note="Volume is what others traded while we recorded, in contracts. “Matched” is the part we could tie to a change in the order book."
    >
      {bets.length ? (
        table(bets.slice(0, 8))
      ) : (
        <p className="mk-quiet">No market could be used.</p>
      )}
      {bets.length > 8 && (
        <details className="mk-details">
          <summary>{plural(bets.length - 8, 'more market')}</summary>
          {table(bets.slice(8))}
        </details>
      )}
      {game.excluded_markets.length > 0 && (
        <details className="mk-details">
          <summary>Markets left out</summary>
          <ul>
            {game.excluded_markets.map((m) => (
              <li key={m.venue + m.family + m.reason}>
                {count(m.markets)} {venueName(m.venue)}{' '}
                {familyName(m.family).toLowerCase()}: {excludedName(m.reason)}
              </li>
            ))}
          </ul>
        </details>
      )}
    </Section>
  );
}
