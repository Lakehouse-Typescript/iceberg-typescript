import { ScanRowLimit } from '../planning/options.js';
import type { ChangelogScanOptions } from './changelog.js';

export type ChangelogReadOptions = Omit<
  ChangelogScanOptions,
  'columns' | 'filter' | 'limit'
>;

export function changePlanning(
  options: ChangelogScanOptions,
  readOptions: ChangelogReadOptions,
  restricted: boolean,
  computesUpdates: boolean,
): ChangelogScanOptions {
  if (readOptions.orc) {
    readOptions.orc = { ...readOptions.orc, missingKey: 'error' };
  }
  const { limit: _limit, ...planning } = options;
  if (restricted || computesUpdates) {
    delete planning.where;
  }
  if (computesUpdates) {
    delete readOptions.where;
  }
  return planning;
}

export async function* limitChangelogEntries<T>(
  entries: AsyncIterable<T, unknown, unknown>,
  limit: ChangelogScanOptions['limit'],
  signal?: AbortSignal,
): AsyncGenerator<T, void, unknown> {
  const remaining = new ScanRowLimit(limit);
  signal?.throwIfAborted();
  if (remaining.remaining === 0) {
    return;
  }
  for await (const entry of entries) {
    yield entry;
    remaining.consume(1);
    if (remaining.remaining === 0) {
      return;
    }
  }
}
