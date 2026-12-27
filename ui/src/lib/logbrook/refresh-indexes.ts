import type { QueryClient } from '@tanstack/react-query';

import { logbrookKeys } from './queries.ts';

/**
 * The part of the query client that `refreshIndexLists` uses.
 */
type IndexCache = Pick<QueryClient, 'cancelQueries' | 'removeQueries' | 'invalidateQueries'>;

/**
 * Evicts all frozen searches after creating or deleting an index, then refreshes both lists. An
 * index name can be reused while cached pages, facets and histograms still count as fresh.
 *
 * Logbrook serves both lists and `/metrics` from one permit and answers `429` while it is taken, so
 * the two requests must not be sent at the same instant: the second refresh starts only after the
 * first one has finished.
 */
export async function refreshIndexLists(client: IndexCache, index: string): Promise<void> {
  const data = { queryKey: logbrookKeys.indexData(index) };
  await client.cancelQueries(data);
  client.removeQueries(data);
  await client.invalidateQueries({ queryKey: logbrookKeys.managedIndexes() });
  await client.invalidateQueries({ queryKey: logbrookKeys.indexes(), exact: true });
}
