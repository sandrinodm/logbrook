import type { QueryClient } from '@tanstack/react-query';

import { hashKey, noop } from '@tanstack/react-query';

import type { LogbrookClient } from '@/lib/logbrook/client';
import type { LogFilters, TimeRange } from '@/lib/logbrook/types';

import { browserClient } from '@/lib/logbrook/client';
import { facetsQuery, histogramQuery, logsInfiniteQuery } from '@/lib/logbrook/queries';

import type { ExplorerSearch } from './search.ts';

import { pickIntervalMs } from './range.ts';
import { filtersOf, resolveTimeRange, textOf } from './search.ts';

/**
 * Horizontal padding of the histogram, in pixels, which the loader subtracts from the window width
 * to guess the chart width before the chart has been measured.
 */
export const HISTOGRAM_PADDING_PX = 32;

/**
 * Everything the explorer's three requests are built from: the index, the frozen range, the filters
 * and the histogram interval.
 */
export type ExplorerPlan = {
  /**
   * Index to read.
   */
  readonly index: string;

  /**
   * Frozen absolute range.
   */
  readonly range: TimeRange;

  /**
   * Filters shared by every request.
   */
  readonly filters: LogFilters;

  /**
   * Histogram bucket duration in milliseconds.
   */
  readonly intervalMs: number;
};

/**
 * Builds the plan for a search and a chart width, or `null` when there is no index to read.
 *
 * The route loader and the component both call this, the loader with a width guessed from the
 * window and the component with the measured one. Because the interval is a rounded step, both
 * normally agree and the component finds its data already in the cache.
 */
export function buildPlan(
  search: ExplorerSearch,
  chartWidthPx: number,
  now: number,
): ExplorerPlan | null {
  const index = textOf(search.index);
  if (index === undefined || index === '') {
    return null;
  }

  const range = resolveTimeRange(search, now);
  const intervalMs = pickIntervalMs(range.to - range.from, chartWidthPx);
  return { index, range, filters: filtersOf(search), intervalMs };
}

/**
 * Returns the log pages, facets and a histogram with matching event and error counts from the same
 * snapshot. The sum of the bucket counts gives the total number of matches.
 */
export function planQueries(plan: ExplorerPlan, client: LogbrookClient = browserClient) {
  const { index, range, filters, intervalMs } = plan;
  return {
    logs: logsInfiniteQuery(index, { ...range, ...filters }, client),
    facets: facetsQuery(index, range, filters, client),
    histogram: histogramQuery(
      index,
      { ...range, ...filters, intervalMs, includeErrors: true },
      client,
    ),
  };
}

/**
 * Starts the three requests without waiting for them, so they run while the route's component chunk
 * downloads. Failures are shown by the component that reads the same queries.
 */
export function startPlanQueries(queryClient: QueryClient, plan: ExplorerPlan): void {
  const queries = planQueries(plan);
  void queryClient.infiniteQuery(queries.logs).catch(noop);
  void queryClient.query(queries.facets).catch(noop);
  void queryClient.query(queries.histogram).catch(noop);
}

/**
 * Releases only the inactive results an automatic refresh successfully replaced. A filter or index
 * change during the refresh belongs to the user's navigation history.
 */
export function releaseRefreshedPlan(
  client: QueryClient,
  previous: ExplorerPlan,
  current: ExplorerPlan,
): void {
  const span = previous.range.to - previous.range.from;
  if (
    previous.range.to === current.range.to ||
    span !== current.range.to - current.range.from ||
    previous.index !== current.index ||
    hashKey([previous.filters]) !== hashKey([current.filters])
  ) {
    return;
  }

  const old = planQueries(previous);
  const next = planQueries(current);
  for (const name of ['logs', 'facets', 'histogram'] as const) {
    if (client.getQueryState(next[name].queryKey)?.status !== 'success') {
      continue;
    }

    client.removeQueries({ queryKey: old[name].queryKey, exact: true, type: 'inactive' });
    // The route loader can prefetch a different bucket width before the chart is measured.
    if (name === 'histogram') {
      const intervalMs = pickIntervalMs(span, guessChartWidth());
      if (intervalMs !== previous.intervalMs) {
        const loader = planQueries({ ...previous, intervalMs });
        client.removeQueries({
          queryKey: loader.histogram.queryKey,
          exact: true,
          type: 'inactive',
        });
      }
    }
  }
}

/**
 * Guesses the chart width before it is measured: the window minus the histogram padding.
 */
export function guessChartWidth(): number {
  if (typeof window === 'undefined') {
    return 1_200;
  }

  return Math.max(0, window.innerWidth - HISTOGRAM_PADDING_PX);
}
