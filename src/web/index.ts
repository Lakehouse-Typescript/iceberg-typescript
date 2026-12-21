/** @module iceberg-typescript/web */

export * from '../index.js';
export { applyTableCommit, validateTableCommitRequirements }
  from '../catalog/rest/apply-commit.js';
export { applyTableCreateCommit }
  from '../catalog/rest/apply-create-commit.js';
export { RestOAuth2Error } from '../catalog/rest/oauth2-session.js';
export { catalogErrorResponseDetails } from '../catalog/errors.js';
export type {
  ListedFile,
  RangeFile,
} from '../io/files/file-io.js';

export {
  countRows,
  planFiles,
} from '../scan/index.js';
export { scanColumns, scanRowBatches, scanRows } from '../scan/public.js';
export { aggregateRows } from '../scan/aggregates.js';
export type { ScanAggregate, ScanAggregateValue } from '../scan/aggregates.js';
export type {
  ColumnBatch,
  ColumnScanOptions,
  CountRowsOptions,
  FileScanTask,
  ScanTaskContext,
  PlanOptions,
} from '../scan/index.js';
export type {
  RestFileIOContext,
  RestTableResponse,
  TableCommit,
} from '../catalog/rest/types.js';
export { decodeAvro } from '../avro/container/index.js';
export type { AvroReadOptions } from '../avro/container/index.js';
export { decodeAvroFile } from '../avro/table/reader.js';
export type { AvroFileReadOptions } from '../avro/table/reader.js';
export { decodeRows } from '../avro/projection/index.js';
export { encodeRows } from '../avro/table/writer.js';
export {
  decodeParquet,
  decodeParquetFile,
  decodeParquetFileRows,
  encodeParquet,
} from '../parquet/index.js';
export type { ParquetFileReadOptions, ParquetReadOptions }
  from '../parquet/read/values/decode.js';
export { decodeOrc, decodeOrcFile } from '../orc/index.js';
export type { OrcBufferReadOptions } from '../orc/read/buffer-reader.js';
export type { OrcFileReadOptions } from '../orc/read/file-reader.js';
