import { keepPreviousData, useQuery } from '@tanstack/react-query';
import {
  parseReport,
  ReportError,
  sliceName,
  type Block,
  type Decision,
  type Direction,
  type GameDocument,
  type ReportIndex,
  type RunDocument,
  type Slice,
  type View,
} from './report-format';

const configured = (
  import.meta.env.VITE_MAKER_REPORT_BASE_URL as string | undefined
)?.replace(/\/+$/, '');

/** Where the report is served. Only the dev server has a default. */
export const REPORT_BASE =
  configured || (import.meta.env.DEV ? '/maker-report' : '');

async function load<T>(name: string, kind: string): Promise<T> {
  if (!REPORT_BASE)
    throw new ReportError('This build has no report address.', 'missing');
  let response: Response;
  try {
    response = await fetch(`${REPORT_BASE}/${name}`, { credentials: 'omit' });
  } catch {
    throw new ReportError('The report server did not answer.', 'missing');
  }
  const type = response.headers.get('content-type') ?? '';
  if (!response.ok || !type.includes('json'))
    throw new ReportError(
      `${name} was not found on the report server.`,
      'missing',
    );
  return parseReport<T>(await response.text(), kind, name);
}

function useReport<T>(name: string | null, kind: string) {
  return useQuery({
    queryKey: ['maker-report', name],
    queryFn: () => load<T>(name!, kind),
    enabled: name !== null,
    staleTime: Infinity,
    retry: false,
    placeholderData: keepPreviousData,
  });
}

export const useIndex = () => useReport<ReportIndex>('index.json', 'index');
export const useDecision = (block: Block | null) =>
  useReport<Decision>(block && `decision/${block}.json`, 'decision');
export const useSlice = (view: View, direction: Direction, enabled = true) =>
  useReport<Slice>(enabled ? sliceName(view, direction) : null, 'slice');
export const useGame = (key: string) =>
  useReport<GameDocument>(
    /^[0-9a-f]{16}$/.test(key) ? `games/${key}/game.json` : null,
    'game',
  );
export const useRun = (key: string, view: View) =>
  useReport<RunDocument>(
    `games/${key}/${view.direction}.${view.scenario}.${view.cell}.json`,
    'run',
  );
