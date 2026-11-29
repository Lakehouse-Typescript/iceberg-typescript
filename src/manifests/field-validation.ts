import { binary } from '../values/index.js';
import { asLong, integer } from '../metadata/values.js';
import { isEntryStatus, type EntryStatus } from './wire.js';
import { IcebergError } from '../errors.js';

export function bytesOrNull(value: unknown): Uint8Array | null {
  return value == null ? null : binary(value);
}

export function optionalLong(value: unknown, label: string): bigint | null {
  return value == null ? null : asLong(value, label);
}

export function optionalInt(value: unknown, label: string): number | null {
  return value == null ? null : integer(value, label);
}

export function nonnegative(value: unknown, label: string): bigint {
  const result = asLong(value, label);
  if (result < 0n) {
    throw new IcebergError('CORRUPT_DATA', `Negative ${label}`);
  }
  return result;
}

export function optionalNonnegativeLong(
  value: unknown,
  label: string,
): bigint | null {
  return value == null ? null : nonnegative(value, label);
}

export function optionalCount(value: unknown, label: string): number | null {
  const result = optionalInt(value, label);
  if (result !== null && result < 0) {
    throw new IcebergError('CORRUPT_DATA', `Negative ${label}`);
  }
  return result;
}

export function nullableArray<T>(
  value: unknown,
  convert: (item: unknown) => T,
  label: string,
): T[] | null {
  if (value == null) {
    return null;
  }
  if (!Array.isArray(value)) {
    throw new IcebergError('CORRUPT_DATA', `Invalid ${label}`);
  }
  return value.map(convert);
}

export function validateEntrySequenceOrder(
  path: string,
  data: bigint | null,
  file: bigint | null,
  manifest: bigint | undefined,
  code: 'CORRUPT_DATA' | 'INVALID_ARGUMENT',
): void {
  if (data !== null && file !== null && data > file) {
    throw new IcebergError(
      code, `Data sequence number exceeds file sequence number for ${path}`,
    );
  }
  if (
    manifest !== undefined &&
    ((data !== null && data > manifest) || (file !== null && file > manifest))
  ) {
    throw new IcebergError(
      code,
      `Entry sequence number exceeds manifest sequence number for ${path}`,
    );
  }
}

export function manifestEntryStatus(status: unknown): EntryStatus {
  if (!isEntryStatus(status)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid manifest entry status ${status}`,
    );
  }
  return status;
}
