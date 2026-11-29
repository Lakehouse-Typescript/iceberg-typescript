import type { ModularParquet } from '../../encryption.js';
import type { ParquetIndexSource } from '../../page-index.js';
import type { RowGroup } from '../../types.js';
import type { ParquetBuffer } from './buffer.js';
import type { CachedParquetRead } from './projection-cache.js';

export function parquetIndexSource(
  source: ParquetBuffer | ModularParquet,
  group: RowGroup,
  index: number,
  footerOffset: number | undefined,
  cachedFile: CachedParquetRead | undefined,
): ParquetIndexSource | undefined {
  if ('group' in source) {
    return source.pageIndexes(group, index);
  }
  if (footerOffset === undefined) {
    return;
  }
  return {
    footerOffset,
    async read(start, end) {
      return new Uint8Array(await source.slice(start, end));
    },
    ...(cachedFile && {
      cached: {
        get(start, end) {
          const cached = cachedFile.cache.get(
            `${cachedFile.key}:index:${start}:${end}`,
          );
          return cached?.kind === 'index' ? cached.index : undefined;
        },
        remember(start, end, index) {
          cachedFile.cache.rememberIndex(
            `${cachedFile.key}:index:${start}:${end}`,
            index,
            end - start,
          );
        },
      },
    }),
  };
}
