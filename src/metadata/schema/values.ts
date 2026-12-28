import { IcebergError } from '../../errors.js';
import type { LongLike } from '../types.js';

export const LONG_MIN = -(1n << 63n);
export const LONG_MAX = (1n << 63n) - 1n;
export const INT_MIN = -(2 ** 31);
export const INT_MAX = 2 ** 31 - 1;
export const MAX_USER_FIELD_ID = INT_MAX - 200;

export function asLong(value: unknown, label: string): bigint {
  let n: bigint | null;
  if (typeof value === 'bigint') {
    n = value;
  } else if (typeof value === 'number' && Number.isSafeInteger(value)) {
    n = BigInt(value);
  } else {
    n = null;
  }
  if (n === null || n < LONG_MIN || n > LONG_MAX) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid signed 64-bit integer for ${label}`,
    );
  }
  return n;
}

export function nullableLong(value: unknown, label: string): bigint | null {
  return value == null ? null : asLong(value, label);
}

export function positiveLongProperty(
  text: string,
  key: string,
  limit?: bigint,
): bigint {
  const value = /^\+?\d+$/.test(text) ? BigInt(text) : 0n;
  if (value < 1n || (limit !== undefined && value > limit)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Invalid property ${key}=${text}`,
    );
  }
  return asLong(value, key);
}

export function metadataTimestamp(value: unknown, label: string): LongLike {
  const exact = asLong(value, label);
  const number = Number(exact);
  return Number.isSafeInteger(number) ? number : exact;
}

export function nextMetadataTimestamp(
  previous: LongLike,
  parent?: LongLike,
): LongLike {
  const latest = parent !== undefined && parent > previous ? parent : previous;
  const next = BigInt(latest) + 1n;
  if (next > LONG_MAX) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Next metadata timestamp exceeds the signed 64-bit range',
    );
  }
  const now = Date.now();
  return next > now ? metadataTimestamp(next, 'metadata timestamp') : now;
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function object(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) {
    throw new IcebergError('INVALID_ARGUMENT', `Expected object for ${label}`);
  }
  return value;
}

export function nullPrototypeRecord<Value>(): Record<string, Value> {
  const record: Record<string, Value> = {};
  Object.setPrototypeOf(record, null);
  return record;
}

export function isArray(value: unknown): value is unknown[] {
  return Array.isArray(value);
}

export function arrayOrUndefined(value: unknown): unknown[] | undefined {
  return isArray(value) ? value : undefined;
}

export function isStringArray(value: unknown): value is string[] {
  if (!isArray(value)) {
    return false;
  }
  for (const item of value) {
    if (typeof item !== 'string') {
      return false;
    }
  }
  return true;
}

export function copyStringArray(value: unknown): string[] | undefined {
  const items = arrayOrUndefined(value);
  if (items === undefined) {
    return;
  }
  const strings: string[] = [];
  for (const item of items) {
    if (typeof item !== 'string') {
      return;
    }
    strings.push(item);
  }
  return strings;
}

export function array(value: unknown, label: string): unknown[] {
  if (!isArray(value)) {
    throw new IcebergError('INVALID_ARGUMENT', `Expected array for ${label}`);
  }
  return value;
}

export function propertyInt(
  metadata: { properties?: Readonly<Record<string, string>> | undefined },
  property: string,
  fallback: number,
): number {
  const text = metadata.properties?.[property];
  if (text === undefined) {
    return fallback;
  }
  const value = Number(text);
  if (!/^\d+$/.test(text) || !Number.isSafeInteger(value)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${property}=${text}`,
    );
  }
  return value;
}

export function isString(value: unknown): value is string {
  return typeof value === 'string';
}

export function string(value: unknown, label: string): string {
  if (!isString(value)) {
    throw new IcebergError('INVALID_ARGUMENT', `Expected string for ${label}`);
  }
  return value;
}

export function integer(value: unknown, label: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Expected safe integer for ${label}`,
    );
  }
  return value;
}

export function nullableInt(value: unknown, label: string): number | null {
  return value == null ? null : integer(value, label);
}

export function metadataId(value: unknown, label: string): number {
  const id = integer(value, label);
  if (id < 0 || id > INT_MAX) {
    throw new IcebergError(
      'INVALID_METADATA',
      id < 0
        ? `Invalid negative ${label}`
        : `Expected non-negative 32-bit integer for ${label}`,
    );
  }
  return id;
}

export function nextMetadataId<K extends 'schema-id' | 'spec-id' | 'order-id'>(
  history: readonly Record<K, number>[],
  key: K,
): number {
  let highest = 0;
  for (const item of history) {
    highest = Math.max(highest, item[key]);
  }
  return metadataId(highest + 1, key);
}

const uuidHex = new Uint8Array(128);
for (const digit of '0123456789abcdefABCDEF') {
  uuidHex[digit.charCodeAt(0)] = 1;
}

function uuidDigits(value: string, start: number, end: number): boolean {
  for (let i = start; i < end; i++) {
    if (!uuidHex[value.charCodeAt(i)]) {
      return false;
    }
  }
  return true;
}

export function isUuid(value: string): boolean {
  return value.length === 36 &&
    value[8] === '-' && value[13] === '-' &&
    value[18] === '-' && value[23] === '-' &&
    uuidDigits(value, 0, 8) && uuidDigits(value, 9, 13) &&
    uuidDigits(value, 14, 18) && uuidDigits(value, 19, 23) &&
    uuidDigits(value, 24, 36);
}

export function optionalMetadataValue(
  record: Record<string, unknown>,
  key: string,
): unknown {
  const value = record[key];
  if (value === null) {
    delete record[key];
    return undefined;
  }
  return value;
}

export function metadataArray(
  record: Record<string, unknown>,
  key: string,
): unknown[] {
  const value = optionalMetadataValue(record, key);
  return value === undefined ? [] : array(value, key);
}

export function checkOptionalStrings(
  record: Record<string, unknown>,
  keys: readonly string[],
): void {
  for (const key of keys) {
    const value = optionalMetadataValue(record, key);
    if (value !== undefined) {
      string(value, key);
    }
  }
}

export function checkOptionalIntegers(
  record: Record<string, unknown>,
  keys: readonly string[],
): void {
  for (const key of keys) {
    const value = optionalMetadataValue(record, key);
    if (value !== undefined) {
      integer(value, key);
    }
  }
}

export function checkOptionalProperties(
  record: Record<string, unknown>,
  key: string,
): void {
  const value = optionalMetadataValue(record, key);
  if (value === undefined) {
    return;
  }
  for (const [name, property] of Object.entries(object(value, key))) {
    string(property, name);
  }
}

export function normalizeLongs(
  record: Record<string, unknown>,
  keys: readonly string[],
): void {
  for (const key of keys) {
    normalizeLong(record, key);
  }
}

export function normalizeLong(
  record: Record<string, unknown>,
  key: string,
): bigint | undefined {
  const value = optionalMetadataValue(record, key);
  if (value !== undefined) {
    const normalized = asLong(value, key);
    record[key] = normalized;
    return normalized;
  }
}

export function stringMap(
  value: unknown,
  label: string,
): Record<string, string> {
  return Object.fromEntries(
    Object.entries(object(value, label)).map(([key, item]) => [
      key,
      string(item, key),
    ]),
  );
}

const versions = Object.freeze({ v1: 1, v2: 2, v3: 3, v4: 4 });
const supported: ReadonlySet<unknown> = new Set(Object.values(versions));

export type FormatVersion = (typeof versions)[keyof typeof versions];
export type UpgradeFormatVersion = FormatVersion;

export const formatVersionProperty = 'format-version';
export const defaultFormatVersion = versions.v2;

export function isFormatVersion(value: unknown): value is FormatVersion {
  return supported.has(value);
}

export function tableCreationVersion(
  explicit: FormatVersion | undefined,
  property: string | undefined,
): FormatVersion | undefined {
  if (explicit !== undefined && !isFormatVersion(explicit)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid formatVersion');
  }
  if (property === undefined) {
    return explicit;
  }
  const version = typeof property === 'string' && /^\+?\d+$/.test(property)
    ? Number(property)
    : undefined;
  if (!isFormatVersion(version)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid format-version property',
    );
  }
  if (explicit !== undefined && explicit !== version) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'formatVersion and format-version must agree',
    );
  }
  return version;
}

export function isUpgradeFormatVersion(
  value: unknown,
): value is UpgradeFormatVersion {
  return isFormatVersion(value);
}

export const mainBranch = 'main';

export function isStoredValueExpression(
  value: unknown,
): value is Record<string, unknown> {
  return (
    isRecord(value) &&
    (value.type === 'literal' ||
      value.type === 'reference' ||
      value.type === 'apply')
  );
}

export function stringValues<const Values extends readonly string[]>(
  ...values: Values
): Readonly<Values> {
  return Object.freeze(values);
}
