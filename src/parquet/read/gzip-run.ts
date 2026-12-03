import type { Compressors } from '../types.js';
import type { ColumnRead } from './file/chunk-plan.js';
import type { ParquetPageLimits } from './limits.js';

export function prepareParquetGzip(
  _input: Uint8Array,
  _start: number,
  _columns: readonly ColumnRead[],
  _limits: ParquetPageLimits | undefined,
  _signal: AbortSignal | undefined,
  _prefixRows: number | undefined,
): Promise<Compressors['GZIP']> | undefined {
  return undefined;
}
