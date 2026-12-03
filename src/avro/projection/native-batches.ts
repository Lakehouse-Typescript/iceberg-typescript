import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { isAscii, isUtf8 } from 'node:buffer';
import { branchType } from '../schema/index.js';
import type { AvroNode } from '../schema/index.js';
import type { WireCursor } from '../container/wire-cursor.js';
import type { RecordRead } from '../container/wire-read.js';
import type { Schema } from '../../metadata/index.js';
import { packUtf8 } from '../../rows/packed-utf8.js';
import type { PackedUtf8 } from '../../rows/packed-utf8.js';
import type { NativeColumnPart } from '../../rows/batches.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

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
  const data = new Uint8Array(requiredValue(
    valueOffsets[length],
    'Avro packed-text terminal offset',
  ));
  for (let row = 0; row < length; row++) {
    const start = requiredValue(
      wireOffsets[row],
      'Avro wire offset for packed-text row',
    );
    const offset = requiredValue(
      valueOffsets[row],
      'Avro packed-text row start offset',
    );
    const size = requiredValue(
      valueOffsets[row + 1],
      'Avro packed-text next-row end offset',
    ) - offset;
    if (size > 32) {
      data.set(payload.subarray(start, start + size), offset);
    } else {
      for (let index = 0; index < size; index++) {
        data[offset + index] = requiredValue(
          payload[start + index],
          'Avro payload byte for packed-text row',
        );
      }
    }
  }
  if (!isAscii(data)) {
    for (let row = 0; row < length; row++) {
      const start = requiredValue(
        valueOffsets[row],
        'Avro packed-text row start offset',
      );
      const end = requiredValue(
        valueOffsets[row + 1],
        'Avro packed-text next-row end offset',
      );
      if (start === end || isUtf8(data.subarray(start, end))) {
        continue;
      }
      // Match the row reader's UTF-8 replacement behavior for malformed input.
      const strings = Array.from(wireOffsets, (offset, index) => {
        if (
          nullBitmap &&
          ((requiredValue(
            nullBitmap[index >>> 3],
            'Avro packed-text null-bitmap byte',
          ) & (1 << (index & 7))) === 0)
        ) {
          return null;
        }
        const size =
          requiredValue(
            valueOffsets[index + 1],
            'Avro packed-text row end offset',
          ) - requiredValue(
            valueOffsets[index],
            'Avro packed-text row start offset',
          );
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
    nullBitmap[row >>> 3] = requiredValue(
      nullBitmap[row >>> 3],
      'Avro writer null-bitmap byte',
    ) | (1 << (row & 7));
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
  const nativeTypes = schema.fields.map(({ type }) =>
    type === 'int' || type === 'string' ? type : undefined
  );
  const strings = nativeTypes.filter((type) => type === 'string').length;
  if (
    !strings ||
    nativeTypes.some((type) => type === undefined)
  ) {
    return;
  }
  const fields = plan.map(({ index, read }, field) => {
    const wire = writer.fields?.[field]?.type;
    const nullBranch = Array.isArray(wire)
      ? wire.findIndex((branch) => branchType(branch) === 'null')
      : -1;
    const type = index === undefined
      ? undefined
      : requiredValue(
        nativeTypes[index],
        `Avro native schema type for projected field ${index}`,
      );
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
      const column = avroColumnWriter(
        source,
        payload,
        length,
        requiredValue(type, 'Avro native column type'),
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
