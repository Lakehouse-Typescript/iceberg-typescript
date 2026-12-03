/** @module iceberg-typescript/orc */

export { decodeOrc, decodeOrcFile } from '../orc/index.js';
export { encodeEncryptedOrc } from '../table/operations.js';
export type { RangeFile } from '../io/files/file-io.js';
export type { ReadProjection } from '../io/read/projection.js';
export type { OrcReadLimitOptions, ReadLimits } from '../io/read/limits.js';
export type { OrcBufferReadOptions } from '../orc/read/buffer-reader.js';
export type { OrcFileReadOptions } from '../orc/read/file-reader.js';
export type {
  OrcColumnKey,
  OrcEncryptionAlgorithm,
  OrcKeyOptions,
  OrcKeyProvider,
  OrcReadOptions,
} from '../orc/read/encryption.js';
export type {
  OrcColumnEncryptionKey,
  OrcColumnEncryptionOptions,
} from '../orc/write/encryption.js';
export type { TableOrcEncryptionOptions } from '../orc/table-encryption.js';
