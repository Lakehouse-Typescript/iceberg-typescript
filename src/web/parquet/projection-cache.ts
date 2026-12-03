import { IcebergError } from '../../errors.js';
import type * as LocalCache from '../../parquet/read/scan/projection-cache.js';

export const reusableParquetFooter: typeof LocalCache.reusableParquetFooter =
  () => undefined;
export const tryCachedIntegerBatches:
  typeof LocalCache.tryCachedIntegerBatches = () => undefined;

function unavailable(): never {
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    'Local Parquet projections require a filesystem cache',
  );
}

export const cachedParquetReadLayout:
  typeof LocalCache.cachedParquetReadLayout = unavailable;
export const cacheParquetProjection: typeof LocalCache.cacheParquetProjection =
  unavailable;
