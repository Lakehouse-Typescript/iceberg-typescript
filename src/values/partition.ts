import { IcebergError } from '../errors.js';
import { decimalMayWiden, decimalParts, fixedSize }
  from '../metadata/schema/schema.js';
import { asLong } from '../metadata/schema/values.js';
import type { IcebergType, Primitive } from '../metadata/index.js';
import {
  binary, decimalValue, floorDivide, formatDecimal, int32, signedBytes,
  uuidBytes,
} from './conversion.js';
import { primitiveValue } from './primitive.js';
import {
  canonicalTemporalLiteral, civilDate, datePartition, isTemporalLiteralType,
  pad,
} from './temporal.js';
import {
  microsecondsPerHour, nanosecondsPerHour, nanosecondsPerMicrosecond,
} from '../units/time.js';

export function partitionKey(
  partition: Readonly<Record<string, unknown>>,
): string {
  return JSON.stringify(
    Object.values(partition).map((value) => {
      if (
        typeof value === 'bigint' ||
        (Number.isSafeInteger(value) && !Object.is(value, -0))
      ) {
        return ['integer', String(value)];
      }
      if (value instanceof Uint8Array) {
        return ['bytes', Buffer.from(value).toString('base64')];
      }
      if (
        typeof value === 'number' &&
        (!Number.isFinite(value) || Object.is(value, -0))
      ) {
        return ['number', Object.is(value, -0) ? '-0' : String(value)];
      }
      return value;
    }),
  );
}

function partitionYear(year: bigint): string {
  return year < 0n ? '-' + pad(-year, 3) : pad(year, 4);
}

function roundedPartitionDecimal(
  value: number,
  precision: number,
): [string, number] {
  const scientific = value.toExponential(precision - 1);
  const separator = scientific.indexOf('e');
  const coefficient = scientific.slice(0, separator);
  const exponent = Number(scientific.slice(separator + 1));
  const power = exponent - precision + 1;
  const digits = BigInt(coefficient.replace('.', ''));
  if (digits > 1n && digits % 2n === 1n) {
    // Java chooses the even coefficient when both decimal candidates are
    // equally close.
    let midpoint = 2n * digits - 1n;
    const factor = 5n ** BigInt(Math.abs(power));
    if (power >= 0 || midpoint % factor === 0n) {
      midpoint = power >= 0 ? midpoint * factor : midpoint / factor;
      if (
        midpoint <= BigInt(Number.MAX_SAFE_INTEGER) &&
        Number(midpoint) * 2 ** (power - 1) === value
      ) {
        const even = String(digits - 1n);
        return [
          precision === 1 ? even : even[0] + '.' + even.slice(1),
          exponent,
        ];
      }
    }
  }
  return [coefficient, exponent];
}

function floatingPartitionValue(value: number, single: boolean): string {
  if (single) {
    value = Math.fround(value);
  }
  if (!Number.isFinite(value)) {
    return String(value);
  }
  if (value === 0) {
    return Object.is(value, -0) ? '-0.0' : '0.0';
  }
  const magnitude = Math.abs(value);
  const powerOfTwo = 2 ** Math.floor(Math.log2(magnitude)) === magnitude;
  const scientific = magnitude < 0.001 || magnitude >= 10_000_000;
  const firstPrecision = scientific ? 2 : 1;
  const limit = single ? 9 : 17;
  const matches = (candidate: number) =>
    (single ? Math.fround(candidate) : candidate) === magnitude;
  let precision = firstPrecision;
  for (;;) {
    let [coefficient, exponent] = roundedPartitionDecimal(
      magnitude,
      precision,
    );
    let candidate = Number(`${coefficient}e${exponent}`);
    if (powerOfTwo && !matches(candidate)) {
      // The rounding interval above a binary power is wider than below it.
      const digits = String(BigInt(coefficient.replace('.', '')) + 1n);
      const nextExponent = exponent + (digits.length > precision ? 1 : 0);
      const firstDigit = digits.charAt(0);
      const nextCoefficient = precision === 1
        ? firstDigit : `${firstDigit}.${digits.slice(1, precision)}`;
      const next = Number(`${nextCoefficient}e${nextExponent}`);
      if (matches(next)) {
        coefficient = nextCoefficient;
        exponent = nextExponent;
        candidate = next;
      }
    }
    if (
      precision === limit ||
      matches(candidate)
    ) {
      const sign = value < 0 ? '-' : '';
      if (scientific) {
        return `${sign}${coefficient}E${exponent}`;
      }
      const text = String(candidate);
      return sign + (text.includes('.') ? text : text + '.0');
    }
    precision++;
  }
}

export function partitionValueString(
  type: Primitive,
  transform: string,
  value: unknown,
): string {
  if (value == null) {
    return 'null';
  }
  if (transform === 'year') {
    return partitionYear(asLong(value, 'year partition') + 1970n);
  }
  if (transform === 'month') {
    const ordinal = asLong(value, 'month partition');
    return `${partitionYear(floorDivide(ordinal, 12n) + 1970n)}-${pad((((
      ordinal % 12n) + 12n) % 12n) + 1n, 2)}`;
  }
  if (type === 'date' || transform === 'hour') {
    const ordinal = asLong(value, `${transform} partition`);
    const days = transform === 'hour' ? floorDivide(ordinal, 24n) : ordinal;
    const [year, month, day] = civilDate(days);
    const date = `${partitionYear(year)}-${pad(month, 2)}-${pad(day, 2)}`;
    return transform === 'hour'
      ? `${date}-${pad(ordinal - days * 24n, 2)}`
      : date;
  }
  if (type === 'time') {
    const time = canonicalTemporalLiteral(type, value);
    const separator = time.indexOf('.');
    if (separator === -1) {
      return time.replace(/:00$/, '');
    }
    const fraction = time.slice(separator + 1);
    return time + '0'.repeat((fraction.length <= 3 ? 3 : 6) - fraction.length);
  }
  if (isTemporalLiteralType(type)) {
    return canonicalTemporalLiteral(type, value);
  }
  if (type === 'binary' || fixedSize(type)) {
    return Buffer.from(binary(value)).toString('base64');
  }
  if (type === 'float' || type === 'double') {
    if (typeof value !== 'number') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Expected number for ${type} partition`,
      );
    }
    return floatingPartitionValue(value, type === 'float');
  }
  const decimal = decimalParts(type);
  if (decimal) {
    const scale = decimal[1];
    const unscaled = decimalValue(type, value);
    const digits = String(unscaled < 0n ? -unscaled : unscaled);
    const exponent = digits.length - scale - 1;
    if (exponent < -6) {
      const coefficient =
        digits.length === 1 ? digits : digits[0] + '.' + digits.slice(1);
      return `${unscaled < 0n ? '-' : ''}${coefficient}E${exponent}`;
    }
    return formatDecimal(unscaled, scale);
  }
  return String(value);
}

function rotate(value: number, bits: number): number {
  return (value << bits) | (value >>> (32 - bits));
}

function mixWord(value: number): number {
  return Math.imul(rotate(Math.imul(value, 0xcc9e2d51), 15), 0x1b873593);
}

function hashBlock(hash: number, word: number): number {
  return (Math.imul(rotate(hash ^ mixWord(word), 13), 5) + 0xe6546b64) | 0;
}

function finishHash(hash: number, length: number): number {
  hash ^= length;
  hash = Math.imul(hash ^ (hash >>> 16), 0x85ebca6b);
  hash = Math.imul(hash ^ (hash >>> 13), 0xc2b2ae35);
  return hash ^ (hash >>> 16);
}

export function murmur3(bytes: Uint8Array): number {
  let hash = 0;
  let offset = 0;
  // Avoid allocating a view for short keys. Keep native reads for large inputs.
  if (bytes.length > 64) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    for (; offset + 4 <= bytes.length; offset += 4) {
      hash = hashBlock(hash, view.getInt32(offset, true));
    }
  } else {
    for (; offset + 4 <= bytes.length; offset += 4) {
      const word = (bytes[offset] ?? 0) | ((bytes[offset + 1] ?? 0) << 8) |
        ((bytes[offset + 2] ?? 0) << 16) | ((bytes[offset + 3] ?? 0) << 24);
      hash = hashBlock(hash, word);
    }
  }
  let tail = 0;
  for (let i = offset; i < bytes.length; i++) {
    tail |= (bytes[i] ?? 0) << ((i - offset) * 8);
  }
  return finishHash(hash ^ mixWord(tail), bytes.length);
}

// Iceberg hashes the low word first, as in an 8-byte little-endian buffer.
function hashLong(low: number, high: number): number {
  return finishHash(hashBlock(hashBlock(0, low), high), 8);
}

// Short ASCII keys are already UTF-8 bytes. Pack them without a Buffer or DataView.
const nonAscii = /[\x80-\uffff]/;

function hashString(value: string): number {
  if (value.length > 64 || nonAscii.test(value)) {
    return murmur3(Buffer.from(value));
  }
  let hash = 0;
  let offset = 0;
  for (; offset + 4 <= value.length; offset += 4) {
    const word =
      value.charCodeAt(offset) |
      (value.charCodeAt(offset + 1) << 8) |
      (value.charCodeAt(offset + 2) << 16) |
      (value.charCodeAt(offset + 3) << 24);
    hash = hashBlock(hash, word);
  }
  let tail = 0;
  for (let i = offset; i < value.length; i++) {
    tail |= value.charCodeAt(i) << ((i - offset) * 8);
  }
  return finishHash(hash ^ mixWord(tail), value.length);
}

export function bucketHash(type: Primitive, value: unknown): number {
  if (type === 'int' || type === 'date') {
    const low = primitiveValue(type, value);
    // Sign extension keeps int buckets stable after promotion to long.
    return hashLong(low, low >> 31);
  }
  if (type === 'string') {
    return hashString(primitiveValue(type, value));
  }
  if (type === 'uuid') {
    return murmur3(uuidBytes(value));
  }
  if (type.startsWith('decimal(') && decimalParts(type)) {
    return murmur3(signedBytes(decimalValue(type, value)));
  }
  const canonical = primitiveValue(type, value);
  if (typeof canonical === 'bigint') {
    const n = type.endsWith('_ns')
      ? floorDivide(canonical, nanosecondsPerMicrosecond)
      : canonical;
    return hashLong(Number(BigInt.asIntN(32, n)), Number(n >> 32n));
  }
  if (type === 'binary' || fixedSize(type)) {
    return murmur3(binary(canonical));
  }
  throw new IcebergError('UNSUPPORTED_FEATURE', `Cannot bucket ${type}`);
}

export function bucketIndex(
  type: Primitive, value: unknown, width: number,
): number {
  return (bucketHash(type, value) & 0x7fffffff) % width;
}

type PartitionTransform =
  | { kind: 'identity' | 'void' | 'year' | 'month' | 'day' | 'hour' }
  | { kind: 'bucket' | 'truncate'; width: number };

export function partitionParameter(
  transform: string,
): PartitionTransform | undefined {
  switch (transform) {
    case 'identity':
    case 'void':
    case 'year':
    case 'month':
    case 'day':
    case 'hour':
      return { kind: transform };
  }
  const match = /^(bucket|truncate)\[(\d+)\]$/.exec(transform);
  const kind = match?.[1];
  const widthText = match?.[2];
  if (
    (kind !== 'bucket' && kind !== 'truncate') || widthText === undefined
  ) {
    return;
  }
  const width = int32(Number(widthText), 'transform width');
  if (width <= 0) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid transform ${transform}`,
    );
  }
  return { kind, width };
}

export function isKnownTransform(transform: string): boolean {
  return partitionParameter(transform) !== undefined;
}

export const maxIntTruncateWidthWithoutOverflow = 0x4000_0000;

export function overflowedJavaIntTruncate(
  value: number,
  width: number,
): number | undefined {
  // Java narrows the intermediate sum before taking the second remainder.
  const sum = (value % width) + width;
  if (sum > 0x7fff_ffff) {
    return (value - ((sum | 0) % width)) | 0;
  }
}

const temporalTypes = new Set([
  'date', 'timestamp', 'timestamptz', 'timestamp_ns', 'timestamptz_ns',
]);
const bucketTypes = new Set([
  'int', 'long', 'time', ...temporalTypes, 'string', 'uuid', 'binary',
]);
const identityTypes = new Set([
  ...bucketTypes, 'boolean', 'unknown', 'float', 'double',
]);

function supportsIdentity(source: string): boolean {
  return identityTypes.has(source) ||
    Boolean(decimalParts(source) || fixedSize(source));
}

function partitionResult(
  kind: PartitionTransform['kind'] | undefined,
  source: IcebergType,
): Primitive | undefined {
  if (source === 'file') {
    return;
  }
  if (kind === 'void') {
    return typeof source === 'string' && supportsIdentity(source)
      ? source
      : 'int';
  }
  if (typeof source === 'string') {
    switch (kind) {
      case 'identity':
        if (supportsIdentity(source)) {
          return source;
        }
        break;
      case 'truncate':
        if (
          ['int', 'long', 'binary', 'string'].includes(source) ||
          decimalParts(source)
        ) {
          return source;
        }
        break;
      case 'bucket':
        if (
          bucketTypes.has(source) ||
          decimalParts(source) ||
          fixedSize(source)
        ) {
          return 'int';
        }
        break;
      case 'day':
        if (temporalTypes.has(source)) {
          return 'date';
        }
        break;
      case 'year':
      case 'month':
      case 'hour':
        if (
          temporalTypes.has(source) &&
          (kind !== 'hour' || source !== 'date')
        ) {
          return 'int';
        }
        break;
    }
  }
}

function unsupportedTransform(transform: string, source: IcebergType): Error {
  return new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported partition or sort transform ${transform} for ${
      typeof source === 'string' ? source : source.type}`,
  );
}

export function transformType(
  transform: string,
  source: IcebergType,
): Primitive {
  const result = partitionResult(partitionParameter(transform)?.kind, source);
  if (result === undefined) {
    throw unsupportedTransform(transform, source);
  }
  return result;
}

export function partitionTypeMayWiden(
  transform: string,
  type: Primitive,
): boolean {
  const kind = partitionParameter(transform)?.kind;
  return (
    (kind === 'identity' || kind === 'truncate') &&
    (type === 'int' ||
      type === 'float' ||
      type === 'unknown' ||
      decimalMayWiden(type))
  );
}

// Width counts Unicode code points. Build only the prefix so a small
// partition key cannot keep the entire source string alive through a slice.
export function truncateString(value: string, width: number): string {
  if (value.length <= width) {
    return value;
  }
  const prefix: string[] = [];
  for (const character of value) {
    prefix.push(character);
    if (prefix.length === width) {
      return prefix.join('');
    }
  }
  return value;
}

export function applyTransform(
  transform: string,
  source: IcebergType,
  value: unknown,
): unknown {
  const parameter = partitionParameter(transform);
  if (!parameter || partitionResult(parameter.kind, source) === undefined) {
    throw unsupportedTransform(transform, source);
  }
  const { kind } = parameter;
  if (kind === 'void' || value == null) {
    return null;
  }
  if (typeof source !== 'string') {
    throw unsupportedTransform(transform, source);
  }
  const primitive = source;
  if (kind === 'bucket') {
    return bucketIndex(primitive, value, parameter.width);
  }
  if (kind === 'truncate' && primitive === 'string') {
    return truncateString(primitiveValue(primitive, value), parameter.width);
  }
  const canonical = primitiveValue(primitive, value);
  if (kind === 'identity') {
    return canonical;
  }
  if (kind === 'truncate') {
    if (primitive === 'binary') {
      // Buffer.slice aliases the input and can retain a whole page.
      return Uint8Array.prototype.slice.call(
        binary(canonical), 0, parameter.width,
      );
    }
    const divisor = BigInt(parameter.width);
    const decimal = decimalParts(primitive);
    if (decimal) {
      return formatDecimal(
        floorDivide(decimalValue(primitive, canonical), divisor) * divisor,
        decimal[1],
      );
    }
    if (typeof canonical !== 'number' && typeof canonical !== 'bigint') {
      throw unsupportedTransform(transform, source);
    }
    const truncated = floorDivide(BigInt(canonical), divisor) * divisor;
    return primitive === 'int'
      ? Number(BigInt.asIntN(32, truncated))
      : BigInt.asIntN(64, truncated);
  }
  if (typeof canonical !== 'number' && typeof canonical !== 'bigint') {
    throw unsupportedTransform(transform, source);
  }
  const n = BigInt(canonical);
  const unitsPerHour = primitive.endsWith('_ns')
    ? nanosecondsPerHour
    : microsecondsPerHour;
  if (kind === 'hour') {
    return Number(BigInt.asIntN(32, floorDivide(n, unitsPerHour)));
  }
  const days = primitive === 'date' ? n : floorDivide(n, unitsPerHour * 24n);
  return datePartition(kind, days);
}
