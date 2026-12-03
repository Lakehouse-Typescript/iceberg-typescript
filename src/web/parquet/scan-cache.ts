import type * as LocalCache from '../../parquet/read/scan-cache.js';

export const localParquetScanCache: LocalCache.ParquetScanCache | undefined =
  undefined;

export const cachedParquetChunks: typeof LocalCache.cachedParquetChunks =
  (entry) => entry.chunks;
