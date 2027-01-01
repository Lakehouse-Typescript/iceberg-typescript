import { PageHeaderField } from '../thrift-fields.js';
import {
  checkReadLimit, hasParquetPageLimits, readLimit,
} from '../../io/read/limits.js';
import type { ParquetReadLimitOptions } from '../../io/read/limits.js';
import {
  defaultParquetPageValues, maxDecodedPageBytes, maxParquetPageField,
} from '../format.js';
import type { WireStruct } from '../thrift.js';
import { nonNegative } from './pages/body.js';

export interface ParquetPageLimits {
  storedBytes: number;
  decodedBytes: number;
  values: number;
}

export const defaultParquetPageLimits: ParquetPageLimits = {
  storedBytes: maxParquetPageField,
  decodedBytes: maxDecodedPageBytes,
  values: defaultParquetPageValues,
};

export function parquetPageLimits(
  limits: ParquetReadLimitOptions | undefined,
): ParquetPageLimits | undefined {
  if (!limits || !hasParquetPageLimits(limits)) {
    return;
  }
  const defaults = defaultParquetPageLimits;
  return {
    storedBytes: readLimit(
      limits.parquetStoredPageBytes, defaults.storedBytes,
      'parquetStoredPageBytes',
    ),
    decodedBytes: readLimit(
      limits.parquetDecodedPageBytes, defaults.decodedBytes,
      'parquetDecodedPageBytes',
    ),
    values: readLimit(
      limits.parquetPageValues, defaults.values, 'parquetPageValues',
    ),
  };
}

export function parquetPageSizes(
  header: WireStruct,
  limits: ParquetPageLimits,
) {
  const stored = nonNegative(
    header[PageHeaderField.compressedPageSize],
    'compressed page size',
  );
  const decoded = nonNegative(
    header[PageHeaderField.uncompressedPageSize],
    'uncompressed page size',
  );
  checkReadLimit(
    stored, limits.storedBytes, 'Parquet stored page size', 'bytes',
    'parquetStoredPageBytes',
  );
  checkReadLimit(
    decoded, limits.decodedBytes, 'Parquet decoded page size', 'bytes',
    'parquetDecodedPageBytes',
  );
  return { stored, decoded };
}
