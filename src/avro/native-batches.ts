import { IcebergError } from '../errors.js';
import { isAscii, isUtf8 } from 'node:buffer';
import { branchType } from './schema.js';
import type { AvroNode } from './schema.js';
import type { WireCursor } from './wire-cursor.js';
import type { RecordRead } from './wire-read.js';
import type { Schema } from '../metadata/index.js';
import { packUtf8 } from '../rows/packed-utf8.js';
import type { PackedUtf8 } from '../rows/packed-utf8.js';
import type { NativeColumnPart } from '../rows/batches.js';
import { bytesPerMebibyte } from '../units/bytes.js';

interface AvroColumnWriter {
  read(row: number): void;
  finish(): NativeColumnPart;
}

export type AvroNativeBatchReader = (
  source: WireCursor,
  payload: Buffer,
  length: number,
) => NativeColumnPart[] | undefined;

function packAvroText(
  payload: Buffer,
  wireOffsets: Int32Array,
  valueOffsets: Int32Array,
  nullCount: number,
  nullBitmap?: Uint8Array,
): PackedUtf8 {
  const length = wireOffsets.length;
  const data = new Uint8Array(valueOffsets[length] ?? 0);
  for (let row = 0; row < length; row++) {
    const start = wireOffsets[row] ?? 0;
    const offset = valueOffsets[row] ?? 0;
    const size = (valueOffsets[row + 1] ?? 0) - offset;
    if (size > 32) {
      data.set(payload.subarray(start, start + size), offset);
    } else {
      for (let index = 0; index < size; index++) {
        data[offset + index] = payload[start + index] ?? 0;
      }
    }
  }
  if (!isAscii(data)) {
    for (let row = 0; row < length; row++) {
      const start = valueOffsets[row] ?? 0;
      const end = valueOffsets[row + 1] ?? 0;
      if (start === end || isUtf8(data.subarray(start, end))) {
        continue;
      }
      // Match the row reader's UTF-8 replacement behavior for malformed input.
      const strings = Array.from(wireOffsets, (offset, index) => {
        if (
          nullBitmap &&
          ((nullBitmap[index >>> 3] ?? 0) & (1 << (index & 7))) === 0
        ) {
          return null;
        }
        const size =
          (valueOffsets[index + 1] ?? 0) - (valueOffsets[index] ?? 0);
        return payload.toString('utf8', offset, offset + size);
      });
      return packUtf8(strings, 'Avro');
    }
  }
  return {
    length,
    nullCount,
    data,
    valueOffsets,
    ...(nullCount && nullBitmap && { nullBitmap }),
  };
}

function avroColumnWriter(
  source: WireCursor,
  payload: Buffer,
  length: number,
  type: 'int' | 'string',
  nullBranch: number,
): AvroColumnWriter {
  let nullCount = 0;
  const nullBitmap =
    nullBranch < 0 ? undefined : new Uint8Array(Math.ceil(length / 8));
  function present(row: number): boolean {
    if (!nullBitmap) {
      return true;
    }
    const branch = source.int();
    if (branch === nullBranch) {
      nullCount++;
      return false;
    }
    if (branch !== 1 - nullBranch) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Avro union index');
    }
    nullBitmap[row >>> 3] = (nullBitmap[row >>> 3] ?? 0) | (1 << (row & 7));
    return true;
  }
  if (type === 'int') {
    const intValues = new Int32Array(length);
    return {
      read(row) {
        if (present(row)) {
          intValues[row] = source.int();
        }
      },
      finish() {
        return nullCount && nullBitmap
          ? { length, nullCount, intValues, nullBitmap }
          : intValues;
      },
    };
  }
  const wireOffsets = new Int32Array(length);
  const valueOffsets = new Int32Array(length + 1);
  let bytes = 0;
  return {
    read(row) {
      if (present(row)) {
        const width = source.int();
        wireOffsets[row] = source.skip(width);
        bytes += width;
      }
      valueOffsets[row + 1] = bytes;
    },
    finish() {
      const packed = packAvroText(
        payload,
        wireOffsets,
        valueOffsets,
        nullCount,
        nullBitmap,
      );
      return {
        length,
        spans: [{ packed, start: 0, end: length, owned: true }],
      };
    },
  };
}

const avroNativeOffsetBudget = 8 * bytesPerMebibyte;

export function avroNativeBatchReader(
  writer: AvroNode,
  schema: Schema,
  plan: readonly RecordRead[],
): AvroNativeBatchReader | undefined {
  const strings = schema.fields.filter(
    (field) => field.type === 'string',
  ).length;
  if (
    !strings ||
    !schema.fields.every(
      (field) => field.type === 'int' || field.type === 'string',
    )
  ) {
    return;
  }
  const fields = plan.map(({ index, read }, field) => {
    const wire = writer.fields?.[field]?.type;
    const nullBranch = Array.isArray(wire)
      ? wire.findIndex((branch) => branchType(branch) === 'null')
      : -1;
    const type = index === undefined ? undefined : schema.fields[index]?.type;
    return { index, read, nullBranch, type };
  });
  const bytesPerRow =
    (strings + schema.fields.length) * Int32Array.BYTES_PER_ELEMENT;
  return (source, payload, length) => {
    if (length * bytesPerRow > avroNativeOffsetBudget) {
      return;
    }
    const output: AvroColumnWriter[] = [];
    const read = fields.map((field) => {
      const { index, type, nullBranch } = field;
      if (index === undefined) {
        return () => {
          field.read(source);
        };
      }
      if (type !== 'int' && type !== 'string') {
        throw new IcebergError('INTERNAL_ERROR', 'Invalid Avro column plan');
      }
      const column = avroColumnWriter(
        source,
        payload,
        length,
        type,
        nullBranch,
      );
      output[index] = column;
      return column.read;
    });
    for (let row = 0; row < length; row++) {
      for (const cell of read) {
        cell(row);
      }
    }
    return output.map((column) => column.finish());
  };
}
