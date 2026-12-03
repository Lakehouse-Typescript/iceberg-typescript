import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import { columnPath, nestedValue } from '../../metadata/schema/fields.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import { fixedSize, singleTransformSource } from '../../metadata/index.js';
import type { PartitionSpec, Primitive, Schema } from '../../metadata/index.js';
import { binary, primitiveValue, uuidBytes } from '../../values/index.js';

export interface CompactionClustering {
  strategy: 'z-order' | 'hilbert';
  columns: readonly ColumnReference[];
}

type Axis = (value: unknown) => bigint;
const signBit = 1n << 63n;
const uint64Mask = (1n << 64n) - 1n;

function byteAxis(bytes: Uint8Array): bigint {
  let word = 0n;
  const length = Math.min(bytes.length, 8);
  for (const byte of bytes.subarray(0, length)) {
    word = (word << 8n) | BigInt(byte);
  }
  return word << BigInt(8 * (8 - length));
}

function primitiveAxis(type: Primitive): Axis | undefined {
  switch (type) {
    case 'boolean':
      return (value) =>
        primitiveValue(type, value) ? 0x8100000000000000n : 0n;
    case 'int':
    case 'date':
      return (value) => BigInt(primitiveValue(type, value)) + signBit;
    case 'long':
    case 'time':
    case 'timestamp':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return (value) => primitiveValue(type, value) + signBit;
    case 'float':
    case 'double': {
      const scratch = Buffer.allocUnsafe(8);
      return (value) => {
        const number = primitiveValue(type, value);
        if (Number.isNaN(number)) {
          return 0xfff8000000000000n;
        }
        scratch.writeDoubleBE(number);
        const bits = scratch.readBigUInt64BE();
        return bits < signBit ? bits ^ signBit : bits ^ uint64Mask;
      };
    }
    case 'string': {
      const scratch = Buffer.alloc(8);
      return (value) => {
        scratch.fill(0);
        scratch.write(primitiveValue(type, value));
        return scratch.readBigUInt64BE();
      };
    }
    case 'uuid':
      return (value) => byteAxis(uuidBytes(value));
    case 'binary':
      return (value) => byteAxis(binary(value));
    default:
      if (fixedSize(type) !== undefined) {
        return (value) => byteAxis(binary(value));
      }
  }
}

// Skilling's axes-to-transpose transform converts unsigned coordinates to
// Hilbert index bits.
function firstValue<T>(values: readonly T[]): T {
  return values.reduce((first) => first);
}

function hilbertAxes(axes: bigint[]): void {
  let first = firstValue(axes);
  for (let bit = signBit; bit > 1n; bit >>= 1n) {
    const lower = bit - 1n;
    for (const [i, axis] of axes.entries()) {
      if ((axis & bit) !== 0n) {
        first ^= lower;
        axes[0] = first;
      } else {
        const swap = (first ^ axis) & lower;
        first ^= swap;
        axes[0] = first;
        axes[i] = axis ^ swap;
      }
    }
  }
  let carry = 0n;
  for (const [i, axis] of axes.entries()) {
    carry ^= axis;
    axes[i] = carry;
  }
  let adjustment = 0n;
  for (let bit = signBit; bit > 1n; bit >>= 1n) {
    if ((carry & bit) !== 0n) {
      adjustment ^= bit - 1n;
    }
  }
  for (const [i, axis] of axes.entries()) {
    axes[i] = axis ^ adjustment;
  }
}

function interleaveAxes(axes: readonly bigint[]): Buffer {
  const bytes = Buffer.allocUnsafe(8 * axes.length);
  for (const [i, axis] of axes.entries()) {
    bytes.writeBigUInt64BE(axis, i * 8);
  }
  const result = Buffer.alloc(bytes.length);
  let position = 0;
  for (let byte = 0; byte < 8; byte++) {
    for (let bit = 7; bit >= 0; bit--) {
      for (let offset = byte; offset < bytes.length; offset += 8) {
        const index = position >> 3;
        result.writeUInt8(
          result.readUInt8(index) |
            (((bytes.readUInt8(offset) >>> bit) & 1) <<
              (7 - (position & 7))),
          index,
        );
        position++;
      }
    }
  }
  return result;
}

export function compactionOrder(
  schema: Schema,
  spec: PartitionSpec,
  { strategy, columns }: CompactionClustering,
): (row: Row) => Buffer {
  if (strategy !== 'z-order' && strategy !== 'hilbert') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Unknown compaction clustering strategy',
    );
  }
  if (!columns.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Choose at least one clustering column',
    );
  }
  const identityIds = new Set(
    spec.fields
      .filter((field) => field.transform === 'identity')
      .map(singleTransformSource),
  );
  const seen = new Set<number>();
  const dimensions = columns.flatMap((name) => {
    const path = columnPath(schema.fields, name);
    const field = path?.at(-1);
    if (!path || !field) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown compaction clustering column ${name}`,
      );
    }
    if (seen.has(field.id)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Duplicate compaction clustering column ${name}`,
      );
    }
    seen.add(field.id);
    if (identityIds.has(field.id)) {
      return [];
    }
    const axis = typeof field.type === 'string' && primitiveAxis(field.type);
    if (!axis) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported type for compaction clustering column ${name}`,
      );
    }
    return [
      (row: Row) => {
        const value = nestedValue(row, path);
        return value === null ? 0n : axis(value);
      },
    ];
  });
  if (!dimensions.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Clustering requires a column outside the output spec identity ' +
        'partitions',
    );
  }
  return (row) => {
    const axes = dimensions.map((axis) => axis(row));
    if (strategy === 'hilbert') {
      hilbertAxes(axes);
    }
    return interleaveAxes(axes);
  };
}
