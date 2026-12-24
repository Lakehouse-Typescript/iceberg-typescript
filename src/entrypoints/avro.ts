/** @module iceberg-typescript/avro */

export { decodeAvro } from '../avro/container/index.js';
export type { AvroReadOptions } from '../avro/container/index.js';
export { decodeAvroFile } from '../avro/table/reader.js';
export type { AvroFileReadOptions } from '../avro/table/reader.js';
export { decodeRows } from '../avro/projection/index.js';
export { encodeRows } from '../avro/table/writer.js';
export type {
  AvroEncodeRowsOptions,
  AvroWriteOptions,
} from '../avro/table/writer.js';
export type { RangeFile } from '../io/files/file-io.js';
export type { AvroReadProjection } from '../io/read/projection.js';
export type { ReadProjection } from '../io/read/projection.js';
export type { AvroReadLimitOptions, ReadLimits } from '../io/read/limits.js';
