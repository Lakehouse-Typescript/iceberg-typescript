import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { OrcKind, Stream } from '../schema.js';
import { orcSignedVarints, orcWriteBits, orcWriteIntegers } from './wire.js';
import {
  binary, decimalValue, primitiveValue, uuidBytes,
} from '../../values/index.js';
import { primitiveValueForWrite } from '../../values/primitive.js';
import { parseTimestampForWrite } from '../../values/temporal.js';
import type { OrcWriteColumn } from './schema.js';
import { checkOrcWriteBytes } from './limits.js';
import { integerBounds, type OrcIntegerBounds } from './statistics.js';
import { nanosecondsPerMicrosecond } from '../../units/time.js';

export interface LocalTimestampColumn {
  column: number;
  values: bigint[];
}

export type WriteColumnStream = (kind: Stream, raw: Buffer) => void;
type WriteTimestamps = (
  column: number, values: readonly bigint[], offsetSeconds: bigint,
) => void;

function writeByteStreams(
  field: OrcWriteColumn['field'],
  nonnull: readonly unknown[],
  stream: WriteColumnStream,
  maxStreamBytes: number,
): void {
  if (typeof field.type !== 'string') {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Expected a primitive ORC field for ${field.name}`,
    );
  }
  const type = field.type;
  const bytes: Uint8Array[] = [];
  let size = 0;
  for (const value of nonnull) {
    let data: Uint8Array;
    if (type === 'string') {
      const text = primitiveValue('string', value);
      if (text.length * 3 > maxStreamBytes - size) {
        checkOrcWriteBytes(
          size + Buffer.byteLength(text), maxStreamBytes,
          'ORC decoded stream size',
        );
      }
      data = Buffer.from(text);
    } else {
      data = type === 'uuid'
        ? uuidBytes(value)
        : binary(primitiveValueForWrite(type, value));
    }
    size += data.length;
    checkOrcWriteBytes(size, maxStreamBytes, 'ORC decoded stream size');
    bytes.push(data);
  }
  stream(Stream.Data, Buffer.concat(bytes, size));
  stream(
    Stream.Length,
    orcWriteIntegers(
      bytes.map((value) => BigInt(value.length)),
      false,
    ),
  );
}

function writeTimestampStreams(
  column: OrcWriteColumn,
  nonnull: readonly unknown[],
  localTimestamps: LocalTimestampColumn[],
  writeTimestamps: WriteTimestamps,
): void {
  const { kind, field } = column;
  const type = field.type;
  if (
    type !== 'timestamp' && type !== 'timestamp_ns' &&
    type !== 'timestamptz' && type !== 'timestamptz_ns'
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Expected an ORC timestamp field for ${field.name}`,
    );
  }
  const multiplier = type.endsWith('_ns') ? 1n : nanosecondsPerMicrosecond;
  const nanos = nonnull.map(
    (value) => parseTimestampForWrite(type, value) * multiplier,
  );
  if (kind === OrcKind.Timestamp) {
    localTimestamps.push({ column: column.column, values: nanos });
  } else {
    writeTimestamps(column.column, nanos, 0n);
  }
}

export function writeScalarColumn(
  column: OrcWriteColumn,
  nonnull: readonly unknown[],
  stream: WriteColumnStream,
  localTimestamps: LocalTimestampColumn[],
  writeTimestamps: WriteTimestamps,
  maxStreamBytes: number,
): OrcIntegerBounds | undefined {
  const { kind, field } = column;
  switch (kind) {
    case OrcKind.Boolean:
      stream(
        Stream.Data,
        orcWriteBits(
          nonnull.map((value) => primitiveValue('boolean', value)),
        ),
      );
      break;
    case OrcKind.Int:
    case OrcKind.Date:
    case OrcKind.Long: {
      const values = nonnull.map((value) => kind === OrcKind.Long
        ? primitiveValue(field.type === 'time' ? 'time' : 'long', value)
        : BigInt(primitiveValue(kind === OrcKind.Int ? 'int' : 'date', value)));
      stream(Stream.Data, orcWriteIntegers(values, true));
      return integerBounds(values, kind === OrcKind.Date ? 'date' : 'integer');
    }
    case OrcKind.Float:
    case OrcKind.Double: {
      const float = kind === OrcKind.Float;
      const width = float ? 4 : 8;
      const size = width * nonnull.length;
      checkOrcWriteBytes(size, maxStreamBytes, 'ORC decoded stream size');
      const bytes = Buffer.allocUnsafe(size);
      for (const [index, value] of nonnull.entries()) {
        if (float) {
          bytes.writeFloatLE(primitiveValue('float', value), index * width);
        } else {
          bytes.writeDoubleLE(primitiveValue('double', value), index * width);
        }
      }
      stream(Stream.Data, bytes);
      break;
    }
    case OrcKind.String:
    case OrcKind.Binary:
      writeByteStreams(field, nonnull, stream, maxStreamBytes);
      break;
    case OrcKind.Timestamp:
    case OrcKind.TimestampInstant:
      writeTimestampStreams(column, nonnull, localTimestamps, writeTimestamps);
      break;
    case OrcKind.Decimal: {
      if (typeof field.type !== 'string') {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Expected an ORC decimal field for ${field.name}`,
        );
      }
      const type = field.type;
      const scale = requiredValue(
        column.decimal,
        "writeScalarColumn column.decimal value",
      )[1];
      const physicalScale = Math.max(0, scale);
      const multiplier = 10n ** BigInt(Math.max(0, -scale));
      stream(
        Stream.Data,
        orcSignedVarints(
          nonnull.map((value) => decimalValue(type, value) * multiplier),
        ),
      );
      stream(
        Stream.Secondary,
        orcWriteIntegers(
          nonnull.map(() => BigInt(physicalScale)),
          true,
        ),
      );
      break;
    }
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported ORC write column ${kind}`,
      );
  }
  return;
}
