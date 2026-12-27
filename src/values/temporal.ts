import { IcebergError } from '../errors.js';
import { asLong, string } from '../metadata/schema/values.js';
import type { IcebergType, Primitive } from '../metadata/index.js';
import { bloomInteger, floorDivide, int32 } from './conversion.js';
import {
  microsecondPrecisionDigits,
  microsecondsPerDay,
  microsecondsPerMillisecond,
  nanosecondPrecisionDigits,
  nanosecondsPerDay,
  nanosecondsPerMillisecond,
  secondsPerDay,
} from '../units/time.js';

const DAYS_PER_MONTH = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

export function parseDate(value: unknown): number {
  if (typeof value === 'number') {
    return int32(value, 'date');
  }
  const text = string(value, 'date');
  const match = /^(\d{4}|\+\d{5,9}|-\d{4,9})-(\d{2})-(\d{2})$/.exec(text);
  if (match?.[1] === undefined) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid date ${text}`);
  }
  const year = BigInt(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const leap = year % 4n === 0n && (year % 100n !== 0n || year % 400n === 0n);
  const limit =
    (DAYS_PER_MONTH[month - 1] ?? 0) + (month === 2 && leap ? 1 : 0);
  if (day < 1 || day > limit || (year === 0n && text.startsWith('-'))) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid date ${text}`);
  }
  return int32(Number(daysFromCivilDate(year, month, day)), 'date');
}

function daysFromCivilDate(year: bigint, month: number, day: number): bigint {
  const adjustedYear = month <= 2 ? year - 1n : year;
  const era = floorDivide(adjustedYear, 400n);
  const yearOfEra = adjustedYear - era * 400n;
  const marchMonth = BigInt(month + (month > 2 ? -3 : 9));
  const dayOfYear = (153n * marchMonth + 2n) / 5n + BigInt(day - 1);
  return (
    era * 146097n +
    yearOfEra * 365n +
    yearOfEra / 4n -
    yearOfEra / 100n +
    dayOfYear -
    719468n
  );
}

export function startOfPartitionDay(
  transform: 'year' | 'month' | 'day',
  period: bigint,
): bigint {
  if (transform === 'day') {
    return period;
  }
  if (transform === 'year') {
    return daysFromCivilDate(1970n + period, 1, 1);
  }
  const years = floorDivide(period, 12n);
  return daysFromCivilDate(1970n + years, Number(period - years * 12n) + 1, 1);
}

export function dateToTimestamp(
  days: number,
  type: 'timestamp' | 'timestamp_ns',
): bigint {
  return asLong(
    BigInt(days) *
      (type === 'timestamp' ? microsecondsPerDay : nanosecondsPerDay),
    type,
  );
}

export function bloomEpochDay(
  type: Primitive,
  value: unknown,
): bigint | undefined {
  const time = bloomInteger(value);
  if (time === undefined || type === 'date') {
    return time;
  }
  if (type !== 'timestamp' && type !== 'timestamp_ns') {
    return;
  }
  const units = type === 'timestamp' ? microsecondsPerDay : nanosecondsPerDay;
  return time % units === 0n ? time / units : undefined;
}

export function parseTime(value: unknown): bigint {
  if (typeof value === 'number' || typeof value === 'bigint') {
    const n = asLong(value, 'time');
    if (n < 0n || n >= microsecondsPerDay) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Time must fall within the day',
      );
    }
    return n;
  }
  return parseClock(
    string(value, 'time'), microsecondPrecisionDigits, 'time',
  );
}

function parseClock(text: string, digits: number, label: string): bigint {
  const match = /^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?$/.exec(text);
  const hour = Number(match?.[1]);
  const minute = Number(match?.[2]);
  const second = Number(match?.[3] ?? 0);
  if (!match || hour > 23 || minute > 59 || second > 59) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid ${label} ${text}`);
  }
  const fraction = match[4] ?? '';
  if (/[1-9]/.test(fraction.slice(digits))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${label} exceeds its supported precision`,
    );
  }
  const whole = BigInt(hour * 3600 + minute * 60 + second);
  return (
    whole * 10n ** BigInt(digits) +
    BigInt(fraction.slice(0, digits).padEnd(digits, '0'))
  );
}

function parseOffset(text: string): bigint {
  const offset = parseClock(text, 0, 'offset');
  if (offset > 18n * 60n * 60n) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid offset ${text}`);
  }
  return offset;
}

export function parseTimestamp(type: string, value: unknown): bigint {
  const nanos = type.endsWith('_ns');
  if (value instanceof Date) {
    return asLong(
      BigInt(value.getTime()) * (nanos
        ? nanosecondsPerMillisecond
        : microsecondsPerMillisecond),
      type,
    );
  }
  if (typeof value === 'number' && type === 'timestamptz') {
    return asLong(asLong(value, type) * microsecondsPerMillisecond, type);
  }
  if (typeof value === 'number' || typeof value === 'bigint') {
    return asLong(value, type);
  }
  const text = string(value, type);
  const match = /^([^T]+)T([^Z+-]+)(Z|[+-]\d{2}:\d{2}(?::\d{2})?)?$/i.exec(
    text,
  );
  if (
    match?.[2] === undefined ||
    Boolean(match[3]) !== type.startsWith('timestamptz')
  ) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid ${type} ${text}`);
  }
  const days = BigInt(parseDate(match[1]));
  const digits = nanos
    ? nanosecondPrecisionDigits
    : microsecondPrecisionDigits;
  const zone = match[3];
  const offset =
    zone && zone.length > 1
      ? parseOffset(zone.slice(1)) *
        (zone.startsWith('-') ? -1n : 1n)
      : 0n;
  return asLong(
    (days * secondsPerDay - offset) * 10n ** BigInt(digits) +
      parseClock(match[2], digits, type),
    type,
  );
}

export function parseTimestampFilterValue(
  type: string,
  value: unknown,
): bigint {
  if (typeof value === 'number') {
    const nanos = type.endsWith('_ns');
    return asLong(
      asLong(value, type) * (nanos
        ? nanosecondsPerMillisecond
        : microsecondsPerMillisecond),
      type,
    );
  }
  return parseTimestamp(type, value);
}

export function parseTimestampForWrite(type: string, value: unknown): bigint {
  if (typeof value === 'number') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Use an ISO timestamp, Date, or bigint to write ${type}`,
    );
  }
  return parseTimestamp(type, value);
}

export type TemporalLiteralType =
  | 'date'
  | 'time'
  | 'timestamp'
  | 'timestamptz'
  | 'timestamp_ns'
  | 'timestamptz_ns';

export function isTemporalLiteralType(
  type: IcebergType,
): type is TemporalLiteralType {
  return (
    type === 'date' ||
    type === 'time' ||
    type === 'timestamp' ||
    type === 'timestamptz' ||
    type === 'timestamp_ns' ||
    type === 'timestamptz_ns'
  );
}

export function pad(value: bigint, width: number): string {
  return String(value).padStart(width, '0');
}

function formatDate(days: bigint): string {
  const [year, month, day] = civilDate(days);
  const yearText =
    year < 0n ? '-' + pad(-year, 4) : (year > 9999n ? '+' : '') + pad(year, 4);
  return `${yearText}-${pad(month, 2)}-${pad(day, 2)}`;
}

function formatClock(units: bigint, digits: number): string {
  const scale = 10n ** BigInt(digits);
  const seconds = units / scale;
  const fraction = pad(units % scale, digits).replace(/0+$/, '');
  const clock = `${pad(seconds / 3600n, 2)}:${pad((seconds / 60n) % 60n,
    2)}:${pad(seconds % 60n, 2)}`;
  return fraction ? clock + '.' + fraction : clock;
}

export function canonicalTemporalLiteral(
  type: TemporalLiteralType,
  value: unknown,
): string {
  if (type === 'date') {
    return formatDate(BigInt(parseDate(value)));
  }
  if (type === 'time') {
    return formatClock(parseTime(value), microsecondPrecisionDigits);
  }
  const digits = type.endsWith('_ns')
    ? nanosecondPrecisionDigits
    : microsecondPrecisionDigits;
  const unitsPerDay = secondsPerDay * 10n ** BigInt(digits);
  const timestamp = parseTimestamp(type, value);
  const days = floorDivide(timestamp, unitsPerDay);
  const offset = type.startsWith('timestamptz') ? '+00:00' : '';
  return `${formatDate(days)}T${formatClock(timestamp - days * unitsPerDay,
    digits)}${offset}`;
}

export function civilDate(
  days: bigint,
): [year: bigint, month: bigint, day: bigint] {
  const shifted = days + 719468n;
  const era = floorDivide(shifted, 146097n);
  const dayOfEra = shifted - era * 146097n;
  const yearOfEra =
    (dayOfEra - dayOfEra / 1460n + dayOfEra / 36524n - dayOfEra / 146096n) /
    365n;
  const dayOfYear =
    dayOfEra - (365n * yearOfEra + yearOfEra / 4n - yearOfEra / 100n);
  const marchMonth = (5n * dayOfYear + 2n) / 153n;
  const month = marchMonth + (marchMonth < 10n ? 3n : -9n);
  const day = dayOfYear - (153n * marchMonth + 2n) / 5n + 1n;
  return [yearOfEra + era * 400n + (month <= 2n ? 1n : 0n), month, day];
}

export function datePartition(
  kind: 'year' | 'month' | 'day',
  days: bigint,
): number {
  if (kind === 'day') {
    return int32(Number(days), 'day transform');
  }
  const [year, month] = civilDate(days);
  const result =
    kind === 'year' ? year - 1970n : (year - 1970n) * 12n + month - 1n;
  return int32(Number(result), `${kind} transform`);
}

// Called after transformType has validated the source and transform.
export function bindDateTransform(transform: string, source: IcebergType) {
  if (
    typeof source !== 'string' ||
    (transform !== 'year' && transform !== 'month' && transform !== 'day')
  ) {
    return;
  }
  const units = source.endsWith('_ns') ? nanosecondsPerDay : microsecondsPerDay;
  let lastDay: bigint | undefined;
  let result = 0;
  return (value: unknown): number | null => {
    if (value == null) {
      return null;
    }
    // Validate every value, including mutable Dates. Only cache the result
    // for the last whole day, after resolving offsets and negative timestamps.
    const days = source === 'date'
      ? BigInt(parseDate(value))
      : floorDivide(parseTimestamp(source, value), units);
    if (days !== lastDay) {
      result = datePartition(transform, days);
      lastDay = days;
    }
    return result;
  };
}
