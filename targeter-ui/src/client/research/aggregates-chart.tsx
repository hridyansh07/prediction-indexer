import { useEffect, useRef } from 'react';
import uPlot from 'uplot';
import 'uplot/dist/uPlot.min.css';

export interface ChartSeries {
  label: string;
  values: (number | null)[];
}

const COLORS = [
  '#8ab4ff',
  '#ffb86b',
  '#7bd88f',
  '#e58bd0',
  '#f0e06a',
  '#6fd6d6',
  '#ff8a80',
  '#b9a2ff',
];

/** Values per period: x is the period's position, the axis shows its label. */
export function AggregatesChart(props: {
  title: string;
  labels: string[];
  series: ChartSeries[];
  height?: number;
}) {
  const host = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = host.current;
    if (!element) return;
    const { labels, series, height = 220 } = props;
    const options: uPlot.Options = {
      width: element.clientWidth || 800,
      height,
      scales: { x: { time: false } },
      series: [
        { label: 'period', value: (_u, v) => labels[Math.round(v)] ?? '' },
        ...series.map((s, i) => ({
          label: s.label,
          stroke: COLORS[i % COLORS.length],
          width: 2,
          spanGaps: false,
          points: { show: labels.length < 60, size: 5 },
        })),
      ],
      axes: [
        {
          stroke: '#9595a3',
          grid: { stroke: '#2d2d37', width: 1 },
          ticks: { stroke: '#2d2d37' },
          incrs: [1, 2, 5, 10, 20, 50, 100, 200, 500],
          // A day label is ~10 characters; keep ticks far enough apart not to collide.
          space: 96,
          values: (_u, ticks) => ticks.map((t) => labels[t] ?? ''),
        },
        {
          stroke: '#9595a3',
          grid: { stroke: '#2d2d37', width: 1 },
          ticks: { stroke: '#2d2d37' },
          size: 56,
        },
      ],
    };
    const data = [
      labels.map((_, i) => i),
      ...series.map((s) => s.values),
    ] as uPlot.AlignedData;
    const plot = new uPlot(options, data, element);
    const observer = new ResizeObserver(() => {
      if (element.clientWidth > 0)
        plot.setSize({ width: element.clientWidth, height });
    });
    observer.observe(element);
    return () => {
      observer.disconnect();
      plot.destroy();
    };
  }, [props]);
  return (
    <figure className="agg-chart">
      <figcaption>{props.title}</figcaption>
      <div ref={host} data-testid="agg-chart" />
    </figure>
  );
}
