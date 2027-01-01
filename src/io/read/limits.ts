import { IcebergError } from '../../errors.js';
import { INT_MAX } from '../../metadata/schema/values.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export const maxParquetFooterBytes = INT_MAX;
export const defaultParquetFooterBytes = 256 * bytesPerMebibyte;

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

export function parquetFooterLimit(value: unknown): number {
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

const limitNames = {
  inFlightReadBytes: true,
  readAheadBufferBytes: true,
  parquetFooterBytes: true,
  parquetStoredPageBytes: true,
  parquetDecodedPageBytes: true,
  parquetPageValues: true,
  avroStoredBlockBytes: true,
  avroDecodedBlockBytes: true,
  avroBlockRecords: true,
  avroCollectionItems: true,
  orcStoredStreamBytes: true,
  orcDecodedStreamBytes: true,
  orcDictionaryItems: true,
  orcCollectionItems: true,
  puffinBlobBytes: true,
  puffinFooterBytes: true,
  equalityDeleteKeyBytes: true,
} satisfies Record<keyof ReadLimits, true>;

function isLimitName(name: string): name is keyof ReadLimits {
  return Object.hasOwn(limitNames, name);
}

const knownLimits = Object.keys(limitNames).filter(isLimitName);

/** Check budget names and values while preserving reader defaults. */
export function validateReadLimits(
  limits: unknown,
): asserts limits is ReadLimits | undefined {
  copyReadLimits(limits);
}

export function copyReadLimits(limits: unknown): ReadLimits | undefined {
  if (limits === undefined) {
    return;
  }
  if (!limits || typeof limits !== 'object' || Array.isArray(limits)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a readLimits object');
  }
  for (const name of Object.keys(limits)) {
    if (!isLimitName(name)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown read limit: ${name}`);
    }
  }
  const copy: ReadLimits = {};
  for (const name of knownLimits) {
    if (!(name in limits)) {
      continue;
    }
    const value: unknown = Reflect.get(limits, name);
    if (value !== undefined) {
      copy[name] = name === 'parquetFooterBytes'
        ? parquetFooterLimit(value) : readLimit(value, 1, name);
    }
  }
  return copy;
}

/** Capture nested budgets before loading a decoder or starting deferred I/O. */
export function captureReadLimits<
  Options extends { readLimits?: ReadLimits | undefined },
>(options: Options): Options {
  const copy = { ...options };
  const limits = Object.hasOwn(copy, 'readLimits')
    ? copy.readLimits : options.readLimits;
  if (limits !== undefined) {
    copy.readLimits = copyReadLimits(limits);
  }
  return copy;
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
  value: unknown,
  fallback: number,
  name: string,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be a positive safe integer`,
    );
  }
  return value;
}

function limitMessage(
  actual: number | bigint, limit: number, resource: string, unit: string,
): string {
  return `${resource} limit exceeded ` +
    `(${actual} ${unit}, limit ${limit} ${unit})`;
}

/** A measured read exceeded a configured or built-in allowance. */
export class IcebergReadLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor(
    readonly resource: string,
    readonly actual: number | bigint,
    readonly limit: number,
    readonly unit = 'bytes',
    /** Public setting for this measurement, when available. */
    readonly limitName?: keyof ReadLimits,
  ) {
    super('DATA_SIZE_LIMIT', limitMessage(actual, limit, resource, unit));
    this.name = 'IcebergReadLimitError';
  }
}

/** Match a measured limit failure, optionally for specific resources. */
export function isIcebergReadLimitError<Resource extends string>(
  error: unknown, resource: Resource, ...others: Resource[]
): error is IcebergReadLimitError & { readonly resource: Resource };
export function isIcebergReadLimitError(
  error: unknown, ...resources: string[]
): error is IcebergReadLimitError;
export function isIcebergReadLimitError(
  error: unknown, ...resources: string[]
): error is IcebergReadLimitError {
  return error instanceof IcebergReadLimitError &&
    (resources.length === 0 || resources.includes(error.resource));
}

export function checkReadLimit(
  actual: number | bigint,
  limit: number,
  resource: string,
  unit = 'bytes',
  limitName?: keyof ReadLimits,
): void {
  if (actual > limit) {
    throw new IcebergReadLimitError(
      resource, actual, limit, unit, limitName,
    );
  }
}

export function checkWriteLimit(
  actual: number | bigint,
  limit: number,
  resource: string,
  unit = 'bytes',
): void {
  if (actual > limit) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT', limitMessage(actual, limit, resource, unit),
    );
  }
}
