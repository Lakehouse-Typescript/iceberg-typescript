/** @module iceberg-typescript/avro */

export { decodeAvro } from '../avro/container.js';
export type { AvroReadOptions } from '../avro/container.js';
export { decodeAvroFile } from '../avro/table-reader.js';
export type { AvroFileReadOptions } from '../avro/table-reader.js';
export { decodeRows } from '../avro/projection.js';
export { encodeRows } from '../avro/table-writer.js';
export type { AvroWriteOptions } from '../avro/table-writer.js';
export type { RangeFile } from '../io/file-io.js';
export type { ReadProjection } from '../io/read-projection.js';
export type { AvroReadLimitOptions, ReadLimits } from '../io/read-limits.js';
