import {
  compareValues, encodeSingleValue, hasBounds,
} from '../../metrics/bounds-values.js';
import { decimalParts } from '../../metadata/schema/schema.js';
import type { Field, Primitive, Schema } from '../../metadata/index.js';
import type { OrcReadProjection, ReadPruning }
  from '../../io/read/projection.js';
import type {
  OrcEncryption,
  OrcStatisticsRange,
  StripeKeys,
} from './encryption.js';
import {
  Calendar,
  OrcKind,
  julianToGregorian,
  type OrcType,
} from '../schema.js';
import { Proto, readOrcStream, zigzag } from '../wire.js';
import { orcFieldColumns } from './file-tail.js';
import type { OrcStreamFormat } from '../read-limits.js';
import type { PredicateBloom, PredicateMetrics }
  from '../../predicate/index.js';
import { dateToTimestamp, floorDivide } from '../../values/index.js';
import {
  millisecondsPerDayBigInt,
  nanosecondsPerMillisecond,
  nanosecondsPerMicrosecond,
} from '../../units/time.js';

interface StatisticsFormat extends OrcStreamFormat {
  calendar: Calendar;
  writer: number;
  writerVersion: number;
  ownWriter?: boolean;
}

type Bounds = readonly [unknown, unknown];

function signed(message: Proto, field: number): bigint | undefined {
  return message.has(field) ? zigzag(message.uint(field)) : undefined;
}

function dateValue(
  day: bigint | undefined,
  type: 'date' | 'timestamp' | 'timestamp_ns',
  calendar: Calendar,
): number | bigint | undefined {
  if (day === undefined || day < -0x80000000n || day > 0x7fffffffn) {
    return;
  }
  const days = julianToGregorian(Number(day), calendar);
  return type === 'date' ? days : dateToTimestamp(days, type);
}

function instantValue(
  message: Proto,
  upper: boolean,
  type: 'timestamptz' | 'timestamptz_ns',
  calendar: Calendar,
): bigint | undefined {
  const millis = signed(message, upper ? 4 : 3);
  if (millis === undefined) {
    return;
  }
  const maxStoredNanos = Number(nanosecondsPerMillisecond);
  const storedNanos = message.number(upper ? 6 : 5, upper ? maxStoredNanos : 1);
  if (storedNanos < 1 || storedNanos > maxStoredNanos) {
    return;
  }
  const day = floorDivide(millis, millisecondsPerDayBigInt);
  // In the hybrid calendar, different leap-day timestamps can map to the same
  // date.
  if (calendar !== Calendar.ProlepticGregorian && day < -141427n) {
    return;
  }
  const nanos = millis * nanosecondsPerMillisecond + BigInt(storedNanos - 1);
  return type === 'timestamptz_ns'
    ? nanos
    : floorDivide(nanos, nanosecondsPerMicrosecond);
}

function floatingBounds(
  stats: Proto,
  orc: OrcType,
  type: Primitive,
): Bounds | undefined {
  if (type !== 'float' && type !== 'double') {
    return;
  }
  const values = stats.messages(3).at(-1);
  if (!values || Number.isNaN(values.double(3))) {
    return;
  }
  const bound = (field: number): number | undefined => {
    const value = values.double(field);
    return value !== undefined && orc.kind === OrcKind.Float
      ? Math.fround(value)
      : value;
  };
  const min = bound(1);
  const max = bound(2);
  if (!Number.isNaN(min) && !Number.isNaN(max)) {
    return [min === 0 ? -0 : min, max === 0 ? 0 : max];
  }
  return;
}

function stringBounds(stats: Proto, type: Primitive): Bounds | undefined {
  if (type !== 'string') {
    return;
  }
  const values = stats.messages(4).at(-1);
  if (values) {
    return [
      values.text(1) ?? values.text(4),
      values.text(2) ?? values.text(5),
    ];
  }
  return;
}

function decimalBounds(
  stats: Proto,
  orc: OrcType,
  type: Primitive,
  format: StatisticsFormat,
): Bounds | undefined {
  if (!decimalParts(type)) {
    return;
  }
  // ORC-517 fixed incorrect bounds for Java's short decimals.
  if (
    format.writer === 0 &&
    format.writerVersion === 6 &&
    (orc.precision === undefined || orc.precision <= 18)
  ) {
    return;
  }
  const values = stats.messages(6).at(-1);
  if (values) {
    return [values.text(1), values.text(2)];
  }
  return;
}

function timestampBounds(
  stats: Proto,
  type: Primitive,
  format: StatisticsFormat,
): Bounds | undefined {
  if (type !== 'timestamptz' && type !== 'timestamptz_ns') {
    return;
  }
  const values = stats.messages(9).at(-1);
  if (values) {
    const lower = instantValue(values, false, type, format.calendar);
    const upper = instantValue(values, true, type, format.calendar);
    if (
      format.calendar === Calendar.ProlepticGregorian ||
      lower !== undefined
    ) {
      return [lower, upper];
    }
  }
  return;
}

function dateBounds(
  stats: Proto,
  type: Primitive,
  format: StatisticsFormat,
): Bounds | undefined {
  if (type !== 'date' && type !== 'timestamp' && type !== 'timestamp_ns') {
    return;
  }
  const values = stats.messages(7).at(-1);
  if (values) {
    return [
      dateValue(signed(values, 1), type, format.calendar),
      dateValue(signed(values, 2), type, format.calendar),
    ];
  }
}

function columnBounds(
  stats: Proto,
  orc: OrcType,
  type: Primitive,
  count: bigint,
  format: StatisticsFormat,
): Bounds | undefined {
  switch (orc.kind) {
    case OrcKind.Boolean: {
      if (type !== 'boolean') {
        return;
      }
      const trueCount = stats.messages(5).at(-1)?.uints(1)[0];
      if (trueCount === undefined || BigInt(trueCount) > count) {
        return;
      }
      return [BigInt(trueCount) === count, trueCount !== 0];
    }
    case OrcKind.Byte:
    case OrcKind.Short:
    case OrcKind.Int:
    case OrcKind.Long: {
      if (type !== 'int' && type !== 'long' && type !== 'time') {
        return;
      }
      const values = stats.messages(2).at(-1);
      if (values) {
        return [signed(values, 1), signed(values, 2)];
      }
      return;
    }
    case OrcKind.Float:
    case OrcKind.Double:
      return floatingBounds(stats, orc, type);
    case OrcKind.String:
    case OrcKind.Varchar:
    case OrcKind.Char:
      return stringBounds(stats, type);
    case OrcKind.Decimal:
      return decimalBounds(stats, orc, type, format);
    case OrcKind.Date:
      return dateBounds(stats, type, format);
    case OrcKind.TimestampInstant:
      return timestampBounds(stats, type, format);

  }
}

function stripeColumns(
  types: readonly OrcType[],
  schema: Schema,
  predicate: ReadonlySet<number>,
  identity: OrcReadProjection['identity'],
): ReadonlyMap<number, Field> {
  const columns = new Map<number, Field>();
  const visit = (column: number, fields: readonly Field[]): void => {
    const node = types[column];
    if (node?.kind !== OrcKind.Struct) {
      return;
    }
    const children = orcFieldColumns(types, node);
    for (const field of fields) {
      if (identity?.has(field.id) || field.type === 'unknown') {
        continue;
      }
      const child = children.get(field.id);
      if (child === undefined) {
        continue;
      }
      if (predicate.has(field.id)) {
        columns.set(child, field);
      }
      if (typeof field.type !== 'string' && field.type.type === 'struct') {
        visit(child, field.type.fields);
      }
    }
  };
  visit(0, schema.fields);
  return columns;
}

export class OrcStripePruning {
  private readonly columns: ReadonlyMap<number, Field>;
  private readonly encryptedColumns = new Set<number>();
  private readonly encrypted = new Map<
    number,
    Map<number, Proto[] | undefined>
  >();
  private publicStats?: Buffer[];

  constructor(
    private readonly types: readonly OrcType[],
    schema: Schema,
    readonly predicate: ReadPruning,
    identity: OrcReadProjection['identity'],
    private readonly format: StatisticsFormat,
    private readonly stripeCount: number,
    encryption: OrcEncryption | undefined,
  ) {
    // Original Java ORC writers could emit bad stripe maximums and string
    // ordering.
    this.columns =
      format.writer === 0 && format.writerVersion === 0 && !format.ownWriter
        ? new Map()
        : stripeColumns(types, schema, predicate.fieldIds, identity);
    for (const { root, last } of encryption?.variants ?? []) {
      for (const column of this.columns.keys()) {
        if (column >= root && column <= last) {
          this.encryptedColumns.add(column);
        }
      }
    }
  }

  get usesPublicStatistics(): boolean {
    return this.columns.size > this.encryptedColumns.size;
  }
  get usesEncryptedStatistics(): boolean {
    return this.encryptedColumns.size > 0;
  }

  setPublicStatistics(bytes: Buffer): void {
    const stats = new Proto(readOrcStream(bytes, this.format)).buffers(1);
    if (stats.length === this.stripeCount) {
      this.publicStats = stats;
    }
  }

  setEncryptedStatistics(
    variant: number,
    column: number,
    bytes?: Buffer,
  ): void {
    const columns =
      this.encrypted.get(variant) ?? new Map<number, Proto[] | undefined>();
    this.encrypted.set(variant, columns);
    const stats =
      bytes &&
      new Proto(readOrcStream(bytes, this.format)).messages(1);
    columns.set(column, stats?.length === this.stripeCount ? stats : undefined);
  }

  *encryptedReads(
    keys: StripeKeys,
    ranges: ReadonlyMap<number, ReadonlyMap<number, OrcStatisticsRange>>,
  ): Iterable<
    { variant: number; column: number; range: OrcStatisticsRange },
    void,
    unknown
  > {
    for (const column of this.encryptedColumns) {
      const variant = keys.columns.get(column);
      if (variant === undefined || this.encrypted.get(variant)?.has(column)) {
        continue;
      }
      const range = ranges.get(variant)?.get(column);
      if (range) {
        yield { variant, column, range };
      }
    }
  }

  statisticColumns(
    keys: StripeKeys | undefined,
  ): Iterable<number, unknown, unknown> {
    return [...this.columns.keys()].filter(
      (column) =>
        !this.encryptedColumns.has(column) || keys?.columns.has(column),
    );
  }

  *bloomColumns(
    keys: StripeKeys | undefined,
  ): Iterable<[number, Field], unknown, unknown> {
    const fields = this.predicate.bloomFieldIds;
    if (!fields?.size) {
      return;
    }
    for (const column of this.statisticColumns(keys)) {
      const field = this.columns.get(column);
      if (field && fields.has(field.id)) {
        yield [column, field];
      }
    }
  }

  mightMatchRows(
    rows: bigint,
    stats: (column: number) => Proto | undefined,
    bloom?: PredicateBloom,
  ): boolean {
    const metrics = this.metrics(rows, stats);
    if (bloom) {
      metrics.mightContain = bloom;
    }
    return this.predicate.mightMatch(metrics);
  }

  mightMatch(
    ordinal: number,
    rows: bigint,
    keys: StripeKeys | undefined,
  ): boolean {
    let clear: Buffer[] | undefined;
    const stripe = this.publicStats?.[ordinal];
    if (stripe) {
      try {
        const stats = new Proto(stripe).buffers(1);
        if (stats.length === this.types.length) {
          clear = stats;
        }
      } catch {
        // Stripe statistics are optional.
      }
    }
    return this.mightMatchRows(rows, (column) => {
      const variant = keys?.columns.get(column);
      if (variant !== undefined) {
        return this.encrypted.get(variant)?.get(column)?.[ordinal];
      }
      const bytes = this.encryptedColumns.has(column)
        ? undefined
        : clear?.[column];
      return bytes && new Proto(bytes);
    });
  }

  private metrics(
    rows: bigint,
    read: (column: number) => Proto | undefined,
  ): PredicateMetrics {
    const valueCounts = new Map<number, bigint>();
    const nullCounts = new Map<number, bigint>();
    const lowerBounds = new Map<number, Uint8Array>();
    const upperBounds = new Map<number, Uint8Array>();
    for (const [column, { id, type }] of this.columns) {
      try {
        const stored = this.types[column];
        const stats = read(column);
        if (!stored || !stats?.has(1)) {
          continue;
        }
        const count = stats.uint(1);
        if (count > rows || (count === rows && stats.uint(10) !== 0n)) {
          continue;
        }
        // Only paths through structs are eligible. Every missing parent
        // contributes one null to its children.
        valueCounts.set(id, rows);
        nullCounts.set(id, rows - count);
        if (count === 0n || typeof type !== 'string' || !hasBounds(type)) {
          continue;
        }
        const bounds = columnBounds(stats, stored, type, count, this.format);
        if (!bounds) {
          continue;
        }
        let [lower, upper] = bounds;
        if (type === 'int' || type === 'date') {
          if (typeof lower === 'bigint') {
            lower = Number(lower);
          }
          if (typeof upper === 'bigint') {
            upper = Number(upper);
          }
        }
        const min =
          lower === undefined ? undefined : encodeSingleValue(type, lower);
        const max =
          upper === undefined ? undefined : encodeSingleValue(type, upper);
        if (min && max && compareValues(type, lower, upper) > 0) {
          continue;
        }
        if (min) {
          lowerBounds.set(id, min);
        }
        if (max) {
          upperBounds.set(id, max);
        }
      } catch {
        // An unusable statistic supplies no bound.
      }
    }
    return {
      recordCount: rows,
      valueCounts,
      nullCounts,
      nanCounts: null,
      lowerBounds,
      upperBounds,
    };
  }
}
