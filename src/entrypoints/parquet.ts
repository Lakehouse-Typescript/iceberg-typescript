/** @module iceberg-typescript/parquet */

export {
  decodeParquet,
  decodeParquetFile,
  decodeParquetFileRows,
} from '../parquet/read/decode.js';
export { encodeParquet } from '../parquet/write/index.js';
export type { ParquetFileReadOptions, ParquetReadOptions }
  from '../parquet/read/decode.js';
export type { RangeFile } from '../io/file-io.js';
export type { ReadProjection } from '../io/read-projection.js';
export type { ParquetReadLimitOptions, ReadLimits }
  from '../io/read-limits.js';
