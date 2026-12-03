import { IcebergError } from '../../errors.js';
import { floorDivide } from '../../values/index.js';
import { OrcKind, Stream } from '../schema.js';
import { writeCollectionColumn } from './collection-streams.js';
import type { OrcWriteEncryption } from './encryption.js';
import { writeScalarColumn } from './scalar-streams.js';
import type { LocalTimestampColumn } from './scalar-streams.js';
import type { OrcWriteColumn } from './schema.js';
import { OrcStripeOutput } from './stripe-output.js';
import type { OrcColumnStatistics } from './statistics.js';
import { checkOrcWriteItems } from './limits.js';
import { orcWriteBits, orcWriteIntegers } from './wire.js';
import {
  nanosecondsPerMillisecond,
  nanosecondsPerMinute,
  nanosecondsPerSecond,
} from '../../units/time.js';

const orcEpochSeconds = 1_420_070_400n;
const timestampGap = -999_000_000n;
const maxTimezoneMinutes = 1439;

export class OrcStripeTimezoneError extends Error {
  readonly icebergCode = 'INVALID_ARGUMENT';

  constructor() {
    super(
      'No fixed ORC writer timezone can represent all local timestamps ' +
        'in this stripe',
    );
  }
}

export interface OrcWriteStripe {
  data: Uint8Array[];
  footer: Uint8Array;
  dataLength: number;
  rowCount: number;
  stats: OrcColumnStatistics[];
  encryptedStats?: OrcColumnStatistics[];
}

function orcTimeParts(timestamp: bigint, offsetSeconds: bigint) {
  const zoned = timestamp - offsetSeconds * nanosecondsPerSecond;
  const seconds = floorDivide(zoned, nanosecondsPerSecond);
  const fraction = zoned - seconds * nanosecondsPerSecond;
  // ORC Java corrects truncated negative seconds when fractional milliseconds
  // are present.
  if (zoned < 0n && zoned >= timestampGap) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Java ORC readers cannot round-trip timestamp instants from −999ms ' +
        'through −1ns at the Unix epoch. Use Avro or Parquet for these values.',
    );
  }
  const stored =
    seconds +
    (seconds < 0n && fraction >= nanosecondsPerMillisecond ? 1n : 0n) -
    orcEpochSeconds +
    offsetSeconds;
  let divisor = 1n;
  let zeros = 0n;
  if (fraction !== 0n && fraction % 100n === 0n) {
    divisor = 100n;
    zeros = 1n;
    while (zeros < 7n && fraction % (divisor * 10n) === 0n) {
      divisor *= 10n;
      zeros++;
    }
  }
  return { seconds: stored, nanos: ((fraction / divisor) << 3n) | zeros };
}

function localTimestampOffset(
  columns: readonly LocalTimestampColumn[],
): number {
  const blocked = new Set<number>();
  const limit = BigInt(maxTimezoneMinutes + 1) * nanosecondsPerMinute;
  for (const { values } of columns) {
    for (const value of values) {
      if (value <= -limit || value >= limit) {
        continue;
      }
      const nextMinute = floorDivide(value, nanosecondsPerMinute) + 1n;
      // A value rules out at most one integral-minute offset.
      if (value - nextMinute * nanosecondsPerMinute >= timestampGap) {
        blocked.add(Number(nextMinute));
      }
    }
  }
  if (!blocked.has(0)) {
    return 0;
  }
  for (let minutes = 1; minutes <= maxTimezoneMinutes; minutes++) {
    if (!blocked.has(-minutes)) {
      return -minutes;
    }
    if (!blocked.has(minutes)) {
      return minutes;
    }
  }
  throw new OrcStripeTimezoneError();
}

function orcTimezone(minutes: number): string {
  if (minutes === 0) {
    return 'UTC';
  }
  const magnitude = Math.abs(minutes);
  const hours = String(Math.floor(magnitude / 60)).padStart(2, '0');
  const rest = String(magnitude % 60).padStart(2, '0');
  return `GMT${minutes < 0 ? '-' : '+'}${hours}:${rest}`;
}

export function encodeOrcStripe(
  root: OrcWriteColumn,
  columnCount: number,
  rows: readonly unknown[],
  compress: (data: Buffer) => Buffer,
  maxStreamBytes: number,
  encryption?: { configuration: OrcWriteEncryption; stripeId: number },
): OrcWriteStripe {
  const output = new OrcStripeOutput(compress, maxStreamBytes, encryption);
  const localTimestamps: LocalTimestampColumn[] = [];

  function writeTimestamps(
    column: number,
    values: readonly bigint[],
    offsetSeconds: bigint,
  ): void {
    const parts = values.map((value) => orcTimeParts(value, offsetSeconds));
    output.writeStream(
      column,
      Stream.Data,
      orcWriteIntegers(
        parts.map((part) => part.seconds),
        true,
      ),
    );
    output.writeStream(
      column,
      Stream.Secondary,
      orcWriteIntegers(
        parts.map((part) => part.nanos),
        false,
      ),
    );
  }

  function writeColumn(
    column: OrcWriteColumn,
    values: readonly unknown[],
  ): void {
    checkOrcWriteItems(values.length);
    const { field, kind } = column;
    const nonnull = values.filter((value) => value != null);
    const hasNull = nonnull.length !== values.length;
    if (hasNull && field.required) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing required field ${field.name}`,
      );
    }
    output.startColumn(column.column, values.length, nonnull.length, hasNull);
    const stream = (kind: Stream, raw: Buffer) =>
      output.writeStream(column.column, kind, raw);
    if (hasNull) {
      stream(
        Stream.Present,
        orcWriteBits(values.map((value) => value != null)),
      );
    }
    switch (kind) {
      case OrcKind.Struct:
      case OrcKind.List:
      case OrcKind.Map:
        writeCollectionColumn(
          column,
          nonnull,
          stream,
          writeColumn,
        );
        break;
      default:
        output.setBounds(column.column, writeScalarColumn(
          column, nonnull, stream, localTimestamps, writeTimestamps,
          maxStreamBytes,
        ));
    }
  }

  writeColumn(root, rows);
  const timezone = localTimestampOffset(localTimestamps);
  for (const { column, values } of localTimestamps) {
    writeTimestamps(column, values, BigInt(timezone * 60));
  }
  return output.finish(columnCount, orcTimezone(timezone), rows.length);
}
