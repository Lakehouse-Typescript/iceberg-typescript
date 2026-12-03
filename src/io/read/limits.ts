import { IcebergError } from '../../errors.js';
import {
  defaultParquetFooterBytes, maxParquetFooterBytes,
} from '../../parquet/format.js';

export interface RangeReadLimitOptions {
  /** Maximum bytes requested by outstanding storage reads. */
  inFlightReadBytes?: number;
}

export interface ParquetReadAheadLimitOptions {
  /** Shared allowance for speculative Parquet ranges and retained buffers. */
  readAheadBufferBytes?: number;
}

export interface AvroReadLimitOptions {
  /** Maximum stored bytes in one Avro object container block. */
  avroStoredBlockBytes?: number;
  /** Maximum decoded bytes in one Avro object container block. */
  avroDecodedBlockBytes?: number;
  /** Maximum records in one Avro object container block. */
  avroBlockRecords?: number;
  /** Maximum array items and map entries across one Avro record. */
  avroCollectionItems?: number;
}

export interface ParquetReadLimitOptions {
  /** Maximum serialized footer bytes per file (default 256 MiB). */
  parquetFooterBytes?: number;
  /** Maximum stored bytes in one Parquet page body. */
  parquetStoredPageBytes?: number;
  /** Maximum uncompressed bytes in one Parquet page body. */
  parquetDecodedPageBytes?: number;
  /** Maximum encoded values in one Parquet data or dictionary page. */
  parquetPageValues?: number;
}

export function parquetFooterLimit(value: number | undefined): number {
  const limit = readLimit(
    value, defaultParquetFooterBytes, 'parquetFooterBytes',
  );
  if (limit > maxParquetFooterBytes) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `parquetFooterBytes must be at most ${maxParquetFooterBytes}`,
    );
  }
  return limit;
}

export interface OrcReadLimitOptions {
  /** Maximum stored bytes in one ORC stream or metadata section read. */
  orcStoredStreamBytes?: number;
  /** Maximum uncompressed bytes in one ORC stream or metadata section read. */
  orcDecodedStreamBytes?: number;
  /** Maximum entries in an ORC string dictionary. */
  orcDictionaryItems?: number;
  /** Maximum items from one ORC list or map column in a decoded batch. */
  orcCollectionItems?: number;
}

export interface PuffinReadLimitOptions {
  /** Maximum decoded bytes in one Puffin blob, including deletion vectors. */
  puffinBlobBytes?: number;
  /** Maximum decoded bytes in a Puffin footer payload. */
  puffinFooterBytes?: number;
}

export interface ReadLimits extends RangeReadLimitOptions, AvroReadLimitOptions,
  ParquetReadAheadLimitOptions, ParquetReadLimitOptions, OrcReadLimitOptions,
  PuffinReadLimitOptions {
  /** Maximum estimated bytes held by distinct equality-delete keys per scan. */
  equalityDeleteKeyBytes?: number;
}

export function hasAvroReadLimits(
  limits: AvroReadLimitOptions | undefined,
): boolean {
  return (
    limits?.avroStoredBlockBytes !== undefined ||
    limits?.avroDecodedBlockBytes !== undefined ||
    limits?.avroBlockRecords !== undefined ||
    limits?.avroCollectionItems !== undefined
  );
}

export function hasParquetPageLimits(
  limits: ParquetReadLimitOptions | undefined,
): boolean {
  return (
    limits?.parquetStoredPageBytes !== undefined ||
    limits?.parquetDecodedPageBytes !== undefined ||
    limits?.parquetPageValues !== undefined
  );
}

export function hasOrcReadLimits(
  limits: OrcReadLimitOptions | undefined,
): boolean {
  return (
    limits?.orcStoredStreamBytes !== undefined ||
    limits?.orcDecodedStreamBytes !== undefined ||
    limits?.orcDictionaryItems !== undefined ||
    limits?.orcCollectionItems !== undefined
  );
}

export function readLimit(
  value: number | undefined,
  fallback: number,
  name: string,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be a positive safe integer`,
    );
  }
  return value;
}

export function checkReadLimit(
  actual: number | bigint,
  limit: number,
  resource: string,
  unit = 'bytes',
): void {
  if (actual > limit) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      `${resource} limit exceeded (${actual} ${unit}, limit ${limit} ${unit})`,
    );
  }
}
