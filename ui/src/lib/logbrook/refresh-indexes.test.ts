import { CancelledError, QueryClient } from '@tanstack/react-query';
import { describe, expect, it } from 'vite-plus/test';

import { logbrookKeys } from './queries.ts';
import { refreshIndexLists } from './refresh-indexes.ts';

/**
 * A fake query client whose invalidations stay pending until the test settles them, and which
 * records what was requested and when.
 */
function fakeClient() {
  const started: Array<{ queryKey: unknown; exact: boolean | undefined }> = [];
  const settlers: Array<() => void> = [];
  return {
    started,
    settlers,
    client: {
      cancelQueries: async () => {},
      removeQueries: () => {},
      invalidateQueries: (filters?: { queryKey?: unknown; exact?: boolean }) => {
        started.push({ queryKey: filters?.queryKey, exact: filters?.exact });
        return new Promise<void>((resolve) => settlers.push(resolve));
      },
    },
  };
}

/**
 * Lets pending promise callbacks run.
 */
async function flush(): Promise<void> {
  await new Promise((done) => setTimeout(done, 0));
}

describe('refreshIndexLists', () => {
  it('evicts all frozen results for a reused name without disturbing other indexes', async () => {
    const client = new QueryClient();
    const range = { from: 1, to: 2 };
    const keys = (name: string) => [
      logbrookKeys.logs(name, range),
      logbrookKeys.logs(name, { ...range, minLevel: 60 }),
      logbrookKeys.facets(name, range, {}),
      logbrookKeys.histogram(name, { ...range, includeErrors: true }),
    ];
    for (const key of [...keys('a'), ...keys('ab')]) {
      client.setQueryData(key, 'old');
    }

    await refreshIndexLists(client, 'a');

    for (const key of keys('a')) {
      expect(client.getQueryState(key)).toBeUndefined();
    }
    for (const key of keys('ab')) {
      expect(client.getQueryData(key)).toBe('old');
    }
  });

  it('aborts in-flight reads before a reused name can receive their results', async () => {
    const client = new QueryClient();
    const key = logbrookKeys.facets('a', { from: 1, to: 2 }, {});
    const response = Promise.withResolvers<string>();
    const started = Promise.withResolvers<AbortSignal>();
    const pending = client
      .query({
        queryKey: key,
        queryFn: ({ signal }) => {
          started.resolve(signal);
          return response.promise;
        },
      })
      .catch((error: unknown) => error instanceof CancelledError);
    const signal = await started.promise;

    await refreshIndexLists(client, 'a');
    client.setQueryData(key, 'new');
    response.resolve('old');

    expect(signal.aborted).toBe(true);
    expect(await pending).toBe(true);
    expect(client.getQueryData(key)).toBe('new');
  });

  it('starts the management list first and the switcher list only after it has finished', async () => {
    const { client, started, settlers } = fakeClient();

    const done = refreshIndexLists(client, 'a');
    await flush();

    expect(started).toEqual([{ queryKey: logbrookKeys.managedIndexes(), exact: undefined }]);

    settlers[0]?.();
    await flush();

    expect(started).toEqual([
      { queryKey: logbrookKeys.managedIndexes(), exact: undefined },
      { queryKey: logbrookKeys.indexes(), exact: true },
    ]);
    settlers[1]?.();
    await done;
  });

  it('does not refresh the switcher list when the first refresh fails', async () => {
    const started: unknown[] = [];
    const client = {
      cancelQueries: async () => {},
      removeQueries: () => {},
      invalidateQueries: (filters?: { queryKey?: unknown }) => {
        started.push(filters?.queryKey);
        return Promise.reject(new Error('refetch failed'));
      },
    };

    await expect(refreshIndexLists(client, 'a')).rejects.toThrow('refetch failed');

    expect(started).toEqual([logbrookKeys.managedIndexes()]);
  });
});
