// Hand-drawn charts for the maker report. They turn exact strings into positions;
// every number a reader sees is formatted straight from the report.
import {
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import {
  BOUNDS,
  CELLS,
  cents,
  clock,
  exact,
  isNegative,
  isZero,
  money,
  plot,
  seconds,
  share,
  signedMoney,
  size,
  type Bound,
  type Figures,
  type HedgeTime,
  type Notice,
  type OrderStory,
  type Performance,
} from './report-format';
import {
  boundName,
  cellName,
  ENDINGS,
  FEE_KEYS,
  MONEY_LINES,
  noticeName,
  reasonName,
  stageName,
  statusName,
} from './labels';

function useWidth<T extends HTMLElement>() {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const element = ref.current;
    if (!element) return;
    const measure = () => setWidth(element.clientWidth);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

interface TipState {
  x: number;
  y: number;
  body: ReactNode;
}

/** One tooltip per chart, shown on hover and on keyboard focus alike. */
function useTip() {
  const box = useRef<HTMLDivElement>(null);
  const [tip, setTip] = useState<TipState | null>(null);
  const show = (target: Element, body: ReactNode) => {
    const frame = box.current?.getBoundingClientRect();
    if (!frame) return;
    const mark = target.getBoundingClientRect();
    const middle = mark.left + mark.width / 2 - frame.left;
    setTip({
      x: Math.min(Math.max(middle, 96), Math.max(96, frame.width - 96)),
      y: mark.top - frame.top,
      body,
    });
  };
  const bind = (body: ReactNode) => ({
    onPointerEnter: (e: React.PointerEvent) => show(e.currentTarget, body),
    onPointerLeave: () => setTip(null),
    onFocus: (e: React.FocusEvent) => show(e.currentTarget, body),
    onBlur: () => setTip(null),
  });
  const element = tip && (
    <div className="mk-tip" style={{ left: tip.x, top: tip.y }} role="status">
      {tip.body}
    </div>
  );
  return { box, bind, element };
}

/** Round axis steps that include zero. */
export function ticks(low: number, high: number, wanted = 5): number[] {
  const span = high - low || 1;
  const rough = span / wanted;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 2.5, 5, 10]
    .map((n) => n * power)
    .find((s) => s >= rough)!;
  const result = [];
  for (let n = Math.ceil(low / step); n * step <= high + step / 1e6; n++)
    result.push(Number((n * step).toPrecision(12)));
  return result;
}

const axisMoney = (value: number, step: number) => {
  const places = Number.isInteger(step) ? 0 : 2;
  return `${value < 0 ? '\u2212' : ''}$${Math.abs(value).toFixed(places)}`;
};

// -- where the money went -----------------------------------------------------------

const negate = (value: string) =>
  isZero(value) ? value : value.startsWith('-') ? value.slice(1) : `-${value}`;

/** Where the money went, to the cent. Hovering over an amount shows every digit. */
export function Bridge({ figures }: { figures: Figures }) {
  const amount = (value: string) => ({
    value,
    text: money(value),
    title: `$${exact(value)}`,
  });
  return (
    <Cascade
      unit="Dollars"
      lines={MONEY_LINES.map((line) => {
        const raw = figures[line.key] ?? '0';
        return {
          ...line,
          ...amount(FEE_KEYS.has(line.key) ? negate(raw) : raw),
        };
      })}
      total={{
        name: figures.net === null ? 'Known part only' : 'Net result',
        ...amount(figures.conditional),
      }}
    />
  );
}

interface CascadeAmount {
  name: string;
  value: string;
  text: string;
  /** The exact amount, shown on hover. */
  title: string;
}

/** Each line starts where the one above ended, so the last bar must meet the total. */
export function Cascade({
  unit,
  lines,
  total,
}: {
  unit: string;
  lines: (CascadeAmount & { key: string; note: string })[];
  total: CascadeAmount;
}) {
  let at = 0;
  const bars = lines.map((line) => {
    const start = at;
    at += plot(line.value);
    return { start, end: at };
  });
  const net = plot(total.value);
  const low = Math.min(0, net, ...bars.flatMap((b) => [b.start, b.end]));
  const high = Math.max(0, net, ...bars.flatMap((b) => [b.start, b.end]));
  const x = (v: number) => ((v - low) / (high - low || 1)) * 100;
  const zero = <span className="mk-zero" style={{ left: `${x(0)}%` }} />;
  const bar = (start: number, end: number, name: string) => (
    <span
      className={`mk-bridge-bar ${name}`}
      style={{
        left: `${x(Math.min(start, end))}%`,
        width: `${Math.abs(x(end) - x(start))}%`,
      }}
    />
  );
  return (
    <table className="mk-bridge">
      <thead className="sr-only">
        <tr>
          <th>Line</th>
          <th>Chart</th>
          <th>{unit}</th>
        </tr>
      </thead>
      <tbody>
        {lines.map((line, i) => (
          <tr key={line.key} className={isZero(line.value) ? 'is-zero' : ''}>
            <th scope="row" title={line.note}>
              {line.name}
            </th>
            <td className="mk-track" aria-hidden="true">
              {zero}
              {bar(
                bars[i].start,
                bars[i].end,
                isNegative(line.value) ? 'neg' : 'pos',
              )}
            </td>
            <td className="mk-num" title={line.title}>
              {line.text}
            </td>
          </tr>
        ))}
      </tbody>
      <tfoot>
        <tr>
          <th scope="row">{total.name}</th>
          <td className="mk-track" aria-hidden="true">
            {zero}
            {bar(0, net, 'net')}
          </td>
          <td className="mk-num" title={total.title}>
            {total.text}
          </td>
        </tr>
      </tfoot>
    </table>
  );
}

// -- how a verdict range compares with zero --------------------------------------------

/** Mean per game with its 90% range, for five speeds and three fill assumptions. */
export function RangePlot({ rows }: { rows: Performance[] }) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const { box, bind, element } = useTip();
  const known = rows.filter((r) => r.mean && r.low && r.high);
  const values = known.flatMap((r) => [
    plot(r.low!.value),
    plot(r.high!.value),
  ]);
  if (!known.length)
    return (
      <p className="mk-quiet">
        No range can be given, because some exposure is unknown.
      </p>
    );
  const low = Math.min(0, ...values);
  const high = Math.max(0, ...values);
  const pad = (high - low) * 0.06 || 1;
  const left = width < 480 ? 86 : 112;
  const line = 15;
  const group = line * 3 + 20;
  const height = group * CELLS.length + 26;
  const x = (v: number) =>
    left + ((v - low + pad) / (high - low + 2 * pad)) * (width - left - 8);
  const steps = ticks(low - pad / 2, high + pad / 2, width < 480 ? 3 : 6);
  return (
    <div ref={box} className="mk-chart">
      <div ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={height}
            role="group"
            aria-label="Net result per game with its 90% range"
          >
            {steps.map((v) => (
              <g key={v}>
                <line
                  x1={x(v)}
                  x2={x(v)}
                  y1={0}
                  y2={height - 22}
                  className={v === 0 ? 'mk-base' : 'mk-grid'}
                />
                <text
                  x={x(v)}
                  y={height - 6}
                  textAnchor="middle"
                  className="mk-axis"
                >
                  {axisMoney(v, Math.abs((steps[1] ?? 1) - steps[0]))}
                </text>
              </g>
            ))}
            {CELLS.map((cell, i) => (
              <g key={cell} transform={`translate(0 ${i * group})`}>
                <text x={0} y={line * 2 + 2} className="mk-axis strong">
                  {cellName(cell)}
                </text>
                {BOUNDS.map((path, j) => {
                  const row = known.find(
                    (r) => r.cell === cell && r.path === path,
                  );
                  if (!row) return null;
                  const y = 10 + j * line;
                  const text = `${boundName[path]}, ${cellName(cell)}: ${signedMoney(row.mean!.value)} per game, range ${signedMoney(row.low!.value)} to ${signedMoney(row.high!.value)}${row.gated ? '' : ', for information only'}`;
                  return (
                    <g
                      key={path}
                      tabIndex={0}
                      role="img"
                      aria-label={text}
                      className={`mk-range b-${path} ${row.gated ? '' : 'open'}`}
                      {...bind(
                        <>
                          <strong>
                            {signedMoney(row.mean!.value)} per game
                          </strong>
                          <span>
                            {signedMoney(row.low!.value)} to{' '}
                            {signedMoney(row.high!.value)}
                          </span>
                          <span>
                            {boundName[path]}
                            {row.gated
                              ? ', counts for the verdict'
                              : ', for information only'}
                          </span>
                        </>,
                      )}
                    >
                      <rect
                        x={x(plot(row.low!.value)) - 6}
                        y={y - line / 2}
                        width={
                          x(plot(row.high!.value)) -
                          x(plot(row.low!.value)) +
                          12
                        }
                        height={line}
                        fill="transparent"
                      />
                      <line
                        x1={x(plot(row.low!.value))}
                        x2={x(plot(row.high!.value))}
                        y1={y}
                        y2={y}
                      />
                      <circle cx={x(plot(row.mean!.value))} cy={y} r={4.5} />
                    </g>
                  );
                })}
              </g>
            ))}
          </svg>
        )}
      </div>
      {element}
      <ul className="mk-legend">
        {BOUNDS.map((b) => (
          <li key={b}>
            <i className={`mk-dot b-${b}`} />
            {boundName[b]}
          </li>
        ))}
        <li>
          <i className="mk-dot open" />
          Hollow: does not count for the verdict
        </li>
      </ul>
    </div>
  );
}

// -- every speed and assumption at once -------------------------------------------------

export interface MatrixCell {
  net: string | null;
  known: string;
  orders: number;
}

export function Matrix({
  caption,
  read,
  selected,
  choose,
  scale,
}: {
  caption: string;
  read: (cell: string, path: Bound) => MatrixCell | null;
  selected: { cell: string; path: Bound } | null;
  choose: (cell: string, path: Bound) => void;
  scale: number;
}) {
  return (
    <table className="mk-matrix">
      <caption>{caption}</caption>
      <thead>
        <tr>
          <th scope="col">
            Post / hedge<span className="sr-only"> delay</span>
          </th>
          {BOUNDS.map((b) => (
            <th scope="col" key={b}>
              {boundName[b]}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {CELLS.map((cell) => (
          <tr key={cell}>
            <th scope="row">{cellName(cell)}</th>
            {BOUNDS.map((path) => {
              const value = read(cell, path);
              if (!value) return <td key={path}>None</td>;
              const amount = plot(value.known);
              const strength = Math.round(
                Math.sqrt(Math.abs(amount) / (scale || 1)) * 46,
              );
              const on = selected?.cell === cell && selected.path === path;
              return (
                <td key={path}>
                  <button
                    type="button"
                    aria-pressed={on}
                    onClick={() => choose(cell, path)}
                    title={`${value.orders} filled orders`}
                    style={{
                      background: `color-mix(in srgb, var(--mk-${amount < 0 ? 'neg' : 'pos'}) ${strength}%, var(--mk-surface))`,
                    }}
                  >
                    {value.net === null ? (
                      <>
                        Unknown
                        <small className="mk-num">
                          known {money(value.known)}
                        </small>
                      </>
                    ) : (
                      money(value.net)
                    )}
                  </button>
                </td>
              );
            })}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

// -- one bar per named row --------------------------------------------------------------

export interface BarRow {
  key: string;
  /** Starts a group of rows on the same scale. */
  heading?: string;
  name: ReactNode;
  value: number;
  text: string;
  note?: string;
}

/** Bars from one shared zero; signed values go left and right of it. */
export function Bars({
  rows,
  signed = false,
}: {
  rows: BarRow[];
  signed?: boolean;
}) {
  const low = Math.min(0, ...rows.map((r) => r.value));
  const high = Math.max(0, ...rows.map((r) => r.value));
  const x = (v: number) => ((v - low) / (high - low || 1)) * 100;
  return (
    <ul className="mk-bars">
      {rows.map((row) => (
        <li key={row.key} title={row.note}>
          {row.heading && <b className="mk-bars-head">{row.heading}</b>}
          <span className="mk-bars-name">{row.name}</span>
          <span className="mk-track" aria-hidden="true">
            <span className="mk-zero" style={{ left: `${x(0)}%` }} />
            <span
              className={`mk-bar ${row.value === 0 ? 'none ' : ''}${signed ? (row.value < 0 ? 'neg' : 'pos') : 'plain'}`}
              style={{
                left: `${x(Math.min(0, row.value))}%`,
                width: `${Math.abs(x(row.value) - x(0))}%`,
              }}
            />
          </span>
          <span className="mk-num">{row.text}</span>
        </li>
      ))}
    </ul>
  );
}

/** A value against its limit. `bad` is the evaluator's or reader's judgement, not ours. */
export function Meter({
  value,
  limit,
  floor = false,
  bad = false,
  label,
}: {
  value: number;
  limit: number;
  floor?: boolean;
  bad?: boolean;
  label: string;
}) {
  const top = Math.max(value, limit) * (floor ? 1.15 : 1) || 1;
  return (
    <span
      className={`mk-meter ${bad ? 'bad' : ''}`}
      role="img"
      aria-label={label}
    >
      <span style={{ width: `${Math.min(100, (value / top) * 100)}%` }} />
      <i style={{ left: `${Math.min(100, (limit / top) * 100)}%` }} />
    </span>
  );
}

// -- what became of the filled contracts --------------------------------------------------

export function Endings({
  figures,
  shares,
}: {
  figures: Record<string, string | null>;
  shares: Record<string, string | null>;
}) {
  return (
    <div>
      <div className="mk-split" aria-hidden="true">
        {ENDINGS.map(
          (e) =>
            !isZero(figures[e.key]) && (
              <span
                key={e.key}
                className={`e-${e.key}`}
                style={{ flexGrow: plot(shares[e.key]) }}
                title={`${e.name}: ${share(shares[e.key])}`}
              />
            ),
        )}
      </div>
      <dl className="mk-endings">
        {ENDINGS.map((e) => (
          <div key={e.key} className={isZero(figures[e.key]) ? 'is-zero' : ''}>
            <dt>
              <i className={`mk-swatch e-${e.key}`} />
              {e.name}
              <small>{e.note}</small>
            </dt>
            <dd>
              {share(shares[e.key] ?? '0')}
              <small>{size(figures[e.key])}</small>
            </dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

export function HedgeTimes({ data }: { data: HedgeTime }) {
  const { box, bind, element } = useTip();
  const top = Math.max(
    ...data.bins.map((b) => plot(b.paired) + plot(b.exited)),
    1e-9,
  );
  const name = (b: HedgeTime['bins'][number]) =>
    b.to_s === null
      ? `over ${seconds(b.over_s)}`
      : isZero(b.over_s)
        ? `up to ${seconds(b.to_s)}`
        : `${seconds(b.over_s)} to ${seconds(b.to_s)}`;
  const short = (b: HedgeTime['bins'][number]) =>
    b.to_s === null ? '30+' : b.to_s.replace(/^0\./, '.');
  return (
    <div ref={box} className="mk-chart mk-times">
      <div className="mk-columns">
        {data.bins.map((b) => {
          const late = Number(b.over_s) >= 2;
          return (
            <div
              key={b.over_s}
              tabIndex={0}
              role="img"
              aria-label={`${name(b)}: ${size(b.paired)} contracts hedged, ${size(b.exited)} sold back`}
              className={late ? 'late' : ''}
              {...bind(
                <>
                  <strong>{name(b)}</strong>
                  <span>{size(b.paired)} hedged</span>
                  <span>{size(b.exited)} sold back</span>
                </>,
              )}
            >
              <span className="mk-stack">
                {!isZero(b.exited) && (
                  <i
                    className="e-exited"
                    style={{ height: `${(plot(b.exited) / top) * 100}%` }}
                  />
                )}
                {!isZero(b.paired) && (
                  <i
                    className={late ? 'e-late_paired' : 'e-on_time'}
                    style={{ height: `${(plot(b.paired) / top) * 100}%` }}
                  />
                )}
              </span>
              <small>{short(b)}</small>
            </div>
          );
        })}
        <span
          className="mk-limit"
          style={{ left: `${(4 / data.bins.length) * 100}%` }}
        >
          2 s limit
        </span>
      </div>
      <p className="mk-axis-title">Seconds from fill to hedge, up to</p>
      {element}
    </div>
  );
}

// -- games ----------------------------------------------------------------------------

export interface GameMark {
  key: string;
  label: string;
  net: string | null;
  known: string;
}

/** Every game from worst to best. Unknown results are hollow, idle games a tick. */
export function GameColumns({
  games,
  open,
}: {
  games: GameMark[];
  open: (key: string) => void;
}) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const { box, bind, element } = useTip();
  const sorted = [...games].sort(
    (a, b) => plot(a.known) - plot(b.known) || (a.key < b.key ? -1 : 1),
  );
  const values = sorted.map((g) => plot(g.known));
  const low = Math.min(0, ...values);
  const high = Math.max(0, ...values);
  const height = 170;
  const left = 54;
  const y = (v: number) => 8 + ((high - v) / (high - low || 1)) * (height - 16);
  const slot = (width - left) / Math.max(1, sorted.length);
  const steps = ticks(low, high, 4);
  return (
    <div ref={box} className="mk-chart">
      <div ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={height}
            role="img"
            aria-label={`${games.length} games from worst to best. The games page lists every value.`}
          >
            {steps.map((v) => (
              <g key={v}>
                <line
                  x1={left}
                  x2={width}
                  y1={y(v)}
                  y2={y(v)}
                  className={v === 0 ? 'mk-base' : 'mk-grid'}
                />
                <text
                  x={left - 8}
                  y={y(v) + 4}
                  textAnchor="end"
                  className="mk-axis"
                >
                  {axisMoney(v, Math.abs((steps[1] ?? 1) - steps[0]))}
                </text>
              </g>
            ))}
            {sorted.map((g, i) => {
              const v = plot(g.known);
              const wide = Math.min(20, Math.max(2, slot - 2));
              return (
                <g
                  key={g.key}
                  className="mk-game-column"
                  onClick={() => open(g.key)}
                  {...bind(
                    <>
                      <strong>
                        {g.net === null ? 'Unknown' : signedMoney(g.net)}
                      </strong>
                      <span>{g.label}</span>
                      {g.net === null && (
                        <span>Known part {signedMoney(g.known)}</span>
                      )}
                    </>,
                  )}
                >
                  <rect
                    x={left + i * slot}
                    y={0}
                    width={slot}
                    height={height}
                    fill="transparent"
                  />
                  <rect
                    x={left + i * slot + (slot - wide) / 2}
                    y={v === 0 ? y(0) - 1 : Math.min(y(v), y(0))}
                    width={wide}
                    height={Math.max(2, Math.abs(y(v) - y(0)))}
                    rx={Math.min(2, wide / 2)}
                    className={`${v === 0 ? 'idle' : v < 0 ? 'neg' : 'pos'} ${g.net === null ? 'open' : ''}`}
                  />
                </g>
              );
            })}
          </svg>
        )}
      </div>
      {element}
    </div>
  );
}

/** One dot per game on a scale that ends at the limit. */
export function LimitStrip({
  games,
  limit,
}: {
  games: { key: string; label: string; value: string }[];
  limit: string;
}) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const { box, bind, element } = useTip();
  const top = Math.max(plot(limit) * 1.08, ...games.map((g) => plot(g.value)));
  const x = (v: number) => 6 + (v / top) * (width - 12);
  const piles = new Map<number, number>();
  const dots = games.map((g) => {
    const column = Math.round(x(plot(g.value)) / 9);
    const level = piles.get(column) ?? 0;
    piles.set(column, level + 1);
    return { ...g, column, level };
  });
  const tallest = Math.max(1, ...piles.values());
  const step = Math.min(9, 90 / tallest);
  const floor = 14 + tallest * step;
  return (
    <div ref={box} className="mk-chart">
      <div ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={floor + 24}
            role="img"
            aria-label={`Worst possible loss of ${games.length} games against a limit of ${money(limit)}`}
          >
            <line x1={0} x2={width} y1={floor} y2={floor} className="mk-base" />
            {ticks(0, top, 5).map((v) => (
              <text
                key={v}
                x={x(v)}
                y={floor + 17}
                textAnchor={v === 0 ? 'start' : 'middle'}
                className="mk-axis"
              >
                {axisMoney(v, 1)}
              </text>
            ))}
            <line
              x1={x(plot(limit))}
              x2={x(plot(limit))}
              y1={0}
              y2={floor}
              className="mk-reference"
            />
            {dots.map((d) => (
              <circle
                key={d.key}
                cx={Math.min(width - 5, Math.max(5, d.column * 9))}
                cy={floor - 6 - d.level * step}
                r={4}
                className={`mk-pip ${plot(d.value) > plot(limit) ? 'neg' : ''}`}
                {...bind(
                  <>
                    <strong>{money(d.value)}</strong>
                    <span>{d.label}</span>
                  </>,
                )}
              />
            ))}
          </svg>
        )}
      </div>
      {element}
    </div>
  );
}

// -- one game --------------------------------------------------------------------------

/** What one order made, unless a gap hides it. */
export const orderResult = (order: OrderStory) =>
  order.status === 'unknown' ? 'Not known' : signedMoney(order.result);

/** Every filled order at its time in the game, by what it earned or lost. */
export function OrderTimeline({
  orders,
  notices,
  length,
  selected,
  choose,
}: {
  orders: OrderStory[];
  notices: Notice[];
  length: string;
  selected: number | null;
  choose: (number: number) => void;
}) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const { box, bind, element } = useTip();
  const values = orders.map((o) => plot(o.result));
  const reach = Math.max(0.05, ...values.map(Math.abs)) * 1.15;
  const height = 210;
  const left = 54;
  const bottom = height - 26;
  const end = Number(length) || 1;
  const x = (s: number) => left + (s / end) * (width - left - 26);
  const y = (v: number) => 20 + ((reach - v) / (2 * reach)) * (bottom - 20);
  const steps = ticks(-reach, reach, 4);
  const minutes = end / 60;
  const gap =
    [1, 5, 10, 15, 30, 60].find((m) => minutes / m <= (width < 480 ? 4 : 9)) ??
    60;
  return (
    <div ref={box} className="mk-chart">
      <div ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={height}
            role="group"
            aria-label="Filled orders through the game"
          >
            {steps.map((v) => (
              <g key={v}>
                <line
                  x1={left}
                  x2={width}
                  y1={y(v)}
                  y2={y(v)}
                  className={v === 0 ? 'mk-base' : 'mk-grid'}
                />
                <text
                  x={left - 8}
                  y={y(v) + 4}
                  textAnchor="end"
                  className="mk-axis"
                >
                  {axisMoney(v, Math.abs((steps[1] ?? 1) - steps[0]))}
                </text>
              </g>
            ))}
            {Array.from(
              { length: Math.floor(minutes / gap) + 1 },
              (_, i) => i * gap,
            ).map((m) => (
              <text
                key={m}
                x={x(m * 60)}
                y={height - 6}
                textAnchor="middle"
                className="mk-axis"
              >
                {clock(String(m * 60))}
              </text>
            ))}
            {notices.map((n, i) => (
              <g
                key={i}
                {...bind(
                  <>
                    <strong>{noticeName(n.kind, n.reason)}</strong>
                    <span>at {clock(n.at)}</span>
                  </>,
                )}
              >
                <rect
                  x={x(Number(n.at)) - 7}
                  y={0}
                  width={14}
                  height={bottom}
                  fill="transparent"
                />
                <line
                  x1={x(Number(n.at))}
                  x2={x(Number(n.at))}
                  y1={6}
                  y2={bottom}
                  className={`mk-stopline ${n.kind}`}
                />
                <path
                  d={`M${x(Number(n.at)) - 5} 2h10l-5 8z`}
                  className={`mk-stopmark ${n.kind}`}
                />
              </g>
            ))}
            {orders.map((o) => {
              const v = plot(o.result);
              const open = o.status === 'held' || o.status === 'unknown';
              return (
                <g
                  key={o.number}
                  tabIndex={0}
                  role="button"
                  aria-pressed={selected === o.number}
                  aria-label={`Order ${o.number + 1} at ${clock(o.opened)}: ${statusName(o.status)}, ${orderResult(o)}`}
                  className={`mk-order ${v < 0 ? 'neg' : 'pos'} ${open ? 'open' : ''} ${selected === o.number ? 'on' : ''}`}
                  onClick={() => choose(o.number)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault();
                      choose(o.number);
                    }
                  }}
                  {...bind(
                    <>
                      <strong>{orderResult(o)}</strong>
                      <span>{statusName(o.status)}</span>
                      <span>
                        {size(o.filled)} at {cents(o.price)}, {clock(o.opened)}
                      </span>
                    </>,
                  )}
                >
                  <circle
                    cx={x(Number(o.opened))}
                    cy={y(v)}
                    r={13}
                    fill="transparent"
                  />
                  <line
                    x1={x(Number(o.opened))}
                    x2={x(Number(o.opened))}
                    y1={y(0)}
                    y2={y(v)}
                  />
                  <circle cx={x(Number(o.opened))} cy={y(v)} r={5.5} />
                </g>
              );
            })}
          </svg>
        )}
      </div>
      {element}
    </div>
  );
}

/** Seconds after the fill: when each hedge left, arrived and what it got. */
export function OrderSteps({ order }: { order: OrderStory }) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const start = Number(order.opened);
  const after = (value: string) => Number(value) - start;
  const last = Math.max(
    ...order.fills.map((f) => after(f.at)),
    ...order.attempts.map((a) => after(a.resolved)),
  );
  const end = Math.max(0.5, last * 1.08);
  const left = width < 520 ? 84 : 104;
  const right = width < 520 ? 6 : 220;
  const row = width < 520 ? 44 : 30;
  const x = (s: number) =>
    left + (s / end) * Math.max(40, width - left - right);
  const height = (order.attempts.length + 1) * row + 26;
  const says = (a: OrderStory['attempts'][number]) => {
    if (a.reason !== 'ok')
      return `Not sent: ${reasonName(a.reason).toLowerCase()}`;
    if (a.filled === null) return 'Result unknown';
    if (isZero(a.filled)) return reasonName(a.outcome);
    return `${a.side === 'buy' ? 'Bought' : 'Sold'} ${size(a.filled)} at ${a.taken.map((t) => cents(t.price)).join(', ')}`;
  };
  return (
    <div className="mk-chart mk-steps" ref={ref}>
      {width > 0 && (
        <svg
          width={width}
          height={height}
          role="img"
          aria-label={`Order ${order.number + 1}, second by second. The table below holds the same steps.`}
        >
          {[2, 5]
            .filter((s) => s < end)
            .map((s) => (
              <g key={s}>
                <line
                  x1={x(s)}
                  x2={x(s)}
                  y1={4}
                  y2={height - 20}
                  className="mk-reference"
                />
              </g>
            ))}
          {ticks(0, end, 4).map((s) => (
            <text
              key={s}
              x={x(s)}
              y={height - 5}
              textAnchor={s ? 'middle' : 'start'}
              className="mk-axis"
            >
              {s === 0 ? 'fill' : `${s} s`}
            </text>
          ))}
          <text x={0} y={18} className="mk-axis strong">
            Our order
          </text>
          <line
            x1={left}
            x2={width - right}
            y1={row / 2}
            y2={row / 2}
            className="mk-grid"
          />
          {order.fills.map((f) => (
            <circle
              key={f.row}
              cx={x(after(f.at))}
              cy={14}
              r={5}
              className={`mk-fill ${f.mode === 'imputed' ? 'open' : ''}`}
            />
          ))}
          {order.attempts.map((a, i) => {
            const y = (i + 1) * row + 14;
            const from = x(after(a.sent));
            const to = Math.max(from + 3, x(after(a.resolved)));
            const got = a.filled !== null && !isZero(a.filled);
            const under = width < 520;
            return (
              <g key={a.id}>
                <text x={0} y={y + 4} className="mk-axis strong">
                  {stageName(a.stage)}
                </text>
                <line
                  x1={left}
                  x2={width - right}
                  y1={y}
                  y2={y}
                  className="mk-grid"
                />
                {a.reason === 'ok' && (
                  <line
                    x1={from}
                    x2={to}
                    y1={y}
                    y2={y}
                    className={`mk-flight ${got ? 'got' : ''}`}
                  />
                )}
                <circle
                  cx={a.reason === 'ok' ? to : from}
                  cy={y}
                  r={5}
                  className={`mk-arrival ${got ? (a.side === 'buy' ? 'got' : 'sold') : 'miss'}`}
                />
                <text
                  x={under ? left : Math.min(to + 12, width - right + 8)}
                  y={under ? y + 20 : y + 4}
                  className="mk-axis"
                >
                  {says(a)}
                </text>
              </g>
            );
          })}
        </svg>
      )}
    </div>
  );
}

/** Highest amount in use within each slice of the game. */
export function CapitalSteps({
  values,
  seconds: length,
  name,
  limit,
}: {
  values: string[];
  seconds: string;
  name: string;
  limit: string;
}) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const { box, element } = useTip();
  const [at, setAt] = useState<number | null>(null);
  const numbers = values.map(Number);
  const peak = numbers.indexOf(Math.max(...numbers));
  const top = Math.max(1, numbers[peak]) * 1.15;
  const height = 110;
  const step = width / values.length;
  const y = (v: number) => height - 18 - (v / top) * (height - 26);
  const line = numbers
    .map((v, i) => `${i ? 'L' : 'M'}${i * step} ${y(v)}H${(i + 1) * step}`)
    .join('');
  const shown = at ?? peak;
  useEffect(() => setAt(null), [values]);
  return (
    <figure className="mk-chart mk-capital" ref={box}>
      <figcaption>
        <b>{name}</b>
        <span>
          {at === null
            ? 'Most in use'
            : `Around ${clock(String((Number(length) * (shown + 0.5)) / values.length))}`}
          : <strong>{money(values[shown])}</strong> of {money(limit)}
        </span>
      </figcaption>
      <div ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={height}
            role="img"
            aria-label={`${name}: most in use ${money(values[peak])} of ${money(limit)}`}
            onPointerMove={(e) => {
              const frame = e.currentTarget.getBoundingClientRect();
              setAt(
                Math.min(
                  values.length - 1,
                  Math.max(0, Math.floor((e.clientX - frame.left) / step)),
                ),
              );
            }}
            onPointerLeave={() => setAt(null)}
          >
            <path d={`${line}V${height - 18}H0Z`} className="mk-area" />
            <path d={line} className="mk-line" />
            <line
              x1={0}
              x2={width}
              y1={height - 18}
              y2={height - 18}
              className="mk-base"
            />
            {at !== null && (
              <line
                x1={(at + 0.5) * step}
                x2={(at + 0.5) * step}
                y1={0}
                y2={height - 18}
                className="mk-cross"
              />
            )}
            <circle
              cx={(shown + 0.5) * step}
              cy={y(numbers[shown])}
              r={4}
              className="mk-peak"
            />
            <text x={0} y={height - 4} className="mk-axis">
              0:00
            </text>
            <text x={width} y={height - 4} textAnchor="end" className="mk-axis">
              {clock(length)}
            </text>
          </svg>
        )}
      </div>
      {element}
    </figure>
  );
}
