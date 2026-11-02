import { useQuery } from '@tanstack/react-query';
import {
  httpFetcher,
  loadAggregates,
  loadView,
  resolveAggregatesBase,
  type Aggregates,
  type ViewName,
} from './aggregates-model';

export const AGGREGATES_BASE = resolveAggregatesBase(
  import.meta.env.VITE_AGGREGATES_BASE_URL as string | undefined,
  import.meta.env.DEV,
);
const fetcher = httpFetcher(AGGREGATES_BASE);

export function useAggregates() {
  return useQuery({
    queryKey: ['research', 'aggregates'],
    queryFn: () => loadAggregates(fetcher),
    staleTime: 60_000,
    retry: false,
  });
}

/** One verified view (including settlement rows and headline totals), cached per version. */
export function useView(
  aggregates: Aggregates | undefined,
  name: ViewName,
  enabled = true,
) {
  return useQuery({
    queryKey: ['research', 'aggregates', aggregates?.pointer.version, name],
    queryFn: () => loadView(fetcher, aggregates!, name),
    enabled: enabled && aggregates !== undefined,
    staleTime: Number.POSITIVE_INFINITY,
    gcTime: 10 * 60_000,
    retry: false,
  });
}
