import { QueryClient, QueryObserver } from '@tanstack/react-query';
import { describe, expect, it } from 'vite-plus/test';

import type { ExplorerPlan } from './plan.ts';

import { buildPlan, guessChartWidth, planQueries, releaseRefreshedPlan } from './plan.ts';
import { pickIntervalMs } from './range.ts';

/**
 * Fills all three cache entries without making an HTTP request.
 */
function cachePlan(client: QueryClient, plan: ExplorerPlan) {
  const queries = planQueries(plan);
  client.setQueryData(queries.logs.queryKey, { pages: [], pageParams: [] });
  client.setQueryData(queries.facets.queryKey, {
    services: [],
    loggers: [],
    hosts: [],
    levels: [],
    sources: [],
  });
  client.setQueryData(queries.histogram.queryKey, { buckets: [] });
  return queries;
}

describe('buildPlan', () => {
  it('returns null without an index', () => {
    expect(buildPlan({ range: '1h', at: 1 }, 1_000, 0)).toBeNull();
  });

  it('freezes the relative range at "at" and picks an interval for the width', () => {
    const plan = buildPlan({ index: 'a', range: '1h', at: 10_000_000, service: 'api' }, 1_400, 0);
    expect(plan).toEqual({
      index: 'a',
      range: { from: 10_000_000 - 3_600_000, to: 10_000_000 },
      filters: { service: 'api' },
      intervalMs: 30_000,
    });
  });
});

describe('planQueries', () => {
  const plan = {
    index: 'a',
    range: { from: 1_000, to: 5_000 },
    filters: { service: 'api', minLevel: 30 },
    intervalMs: 1_000,
  };

  it('keys the three requests on the same frozen range and filters', () => {
    const queries = planQueries(plan);
    expect(queries.logs.queryKey).toEqual([
      'logbrook',
      'index',
      'a',
      'logs',
      {
        limit: 500,
        from: 1_000,
        to: 5_000,
        service: 'api',
        minLevel: 30,
      },
    ]);
    expect(queries.facets.queryKey[5]).toEqual({ service: 'api', minLevel: 30 });
  });

  it.each([30, 60])('asks for both counts in one histogram at level %i', (minLevel) => {
    const filters = { ...plan.filters, minLevel };
    const queries = planQueries({ ...plan, filters });
    expect(Object.keys(queries).sort()).toEqual(['facets', 'histogram', 'logs']);
    expect(queries.histogram.queryKey[4]).toEqual({
      ...plan.range,
      ...filters,
      intervalMs: plan.intervalMs,
      includeErrors: true,
    });
  });

  it('gives a new logs key when the range is frozen again, so paging restarts', () => {
    const later = planQueries({ ...plan, range: { from: 2_000, to: 6_000 } });
    expect(later.logs.queryKey).not.toEqual(planQueries(plan).logs.queryKey);
  });

  it('keeps only the latest automatic refresh alongside other searches', () => {
    const client = new QueryClient();
    const history = [
      { ...plan, index: 'b' },
      { ...plan, filters: { ...plan.filters, logger: 'http' } },
      { ...plan, range: { from: 0, to: 5_000 } },
    ].map((entry) => cachePlan(client, entry));
    let previous = plan;
    cachePlan(client, previous);

    for (let i = 1; i < 72; i += 1) {
      const current = { ...plan, range: { from: i * 5_000 + 1_000, to: i * 5_000 + 5_000 } };
      cachePlan(client, current);
      releaseRefreshedPlan(client, previous, current);
      previous = current;
    }

    expect(client.getQueryCache().getAll()).toHaveLength(12);
    for (const queries of [...history, planQueries(previous)]) {
      for (const { queryKey } of Object.values(queries)) {
        expect(client.getQueryState(queryKey)?.status).toBe('success');
      }
    }
  });

  it('preserves active results and results without a successful replacement', () => {
    const client = new QueryClient();
    const old = cachePlan(client, plan);
    const current = { ...plan, range: { from: 6_000, to: 10_000 } };
    const next = cachePlan(client, current);
    client.removeQueries({ queryKey: next.logs.queryKey });
    const observer = new QueryObserver(client, old.facets);
    const unsubscribe = observer.subscribe(() => {});
    try {
      releaseRefreshedPlan(client, plan, current);
      expect(client.getQueryData(old.logs.queryKey)).toBeDefined();
      expect(client.getQueryData(old.facets.queryKey)).toBeDefined();
      expect(client.getQueryData(old.histogram.queryKey)).toBeUndefined();
    } finally {
      unsubscribe();
    }
  });

  it('also releases the histogram prefetched before the chart was measured', () => {
    const client = new QueryClient();
    const intervalMs = pickIntervalMs(plan.range.to - plan.range.from, guessChartWidth());
    expect(intervalMs).not.toBe(plan.intervalMs);
    const loader = cachePlan(client, { ...plan, intervalMs });
    const measured = cachePlan(client, plan);
    const current = { ...plan, range: { from: 6_000, to: 10_000 } };
    cachePlan(client, current);
    releaseRefreshedPlan(client, plan, current);
    expect(client.getQueryData(loader.histogram.queryKey)).toBeUndefined();
    expect(client.getQueryData(measured.histogram.queryKey)).toBeUndefined();
  });

  it('leaves the previous search intact if a filter changed during a refresh', () => {
    const client = new QueryClient();
    cachePlan(client, plan);
    const current = { ...plan, filters: {}, range: { from: 6_000, to: 10_000 } };
    cachePlan(client, current);
    releaseRefreshedPlan(client, plan, current);
    expect(client.getQueryCache().getAll()).toHaveLength(6);
  });
});
