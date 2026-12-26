import { isAscii, isUtf8 } from 'node:buffer';
import { IcebergError } from '../../../errors.js';
import { requiredValue } from '../../../required-value.js';
import type { PackedUtf8 } from '../../../rows/packed-utf8.js';
import { ParquetReadCursor } from '../file/cursor.js';
import { parquetUtf8Value } from '../values/index.js';
import { utf8PageBudget } from './dictionary.js';
import type { LevelValues } from './levels.js';
import {
  readDeltaByteLayout, readParquetDeltaBytes, type DeltaByteLayout,
} from './packed.js';

interface TextRows {
  count: number;
  definitions: LevelValues | undefined;
  presentLevel: number;
}

export function decodeDeltaText(
  payload: Uint8Array,
  present: number,
  prefixes: boolean,
  rows: TextRows | undefined,
): Uint8Array[] | string[] | PackedUtf8 {
  const cursor = new ParquetReadCursor(payload);
  const layout = readDeltaByteLayout(cursor, present, prefixes);
  const suffixes = cursor.bytes.subarray(cursor.offset);
  const ascii = isAscii(suffixes);
  const packed = rows && packDeltaText(cursor, layout, rows, ascii);
  const decoded = packed ?? (ascii
    ? readAsciiDeltaValues(cursor, suffixes, layout)
    : readParquetDeltaBytes(cursor, layout));
  if (cursor.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing Parquet page values',
    );
  }
  return decoded;
}

function packDeltaText(
  cursor: ParquetReadCursor,
  { starts, lengths, decoded }: DeltaByteLayout,
  { count, definitions, presentLevel }: TextRows,
  ascii: boolean,
): PackedUtf8 | undefined {
  const nullCount = count - lengths.length;
  const bitmapSize = nullCount ? Math.ceil(count / 8) : 0;
  if (decoded + (count + 1) * 4 + bitmapSize > utf8PageBudget) {
    return;
  }
  const nullBitmap = bitmapSize ? new Uint8Array(bitmapSize) : undefined;
  const valueOffsets = new Int32Array(count + 1);
  const data = new Uint8Array(decoded);
  // Length-only pages already contain contiguous text. Own the bytes so
  // returned batches never alias a borrowed input buffer.
  if (!starts) {
    data.set(cursor.take(decoded));
  }
  let previous = 0;
  let output = 0;
  let index = 0;
  for (let row = 0; row < count; row++) {
    if (nullBitmap) {
      if (definitions?.[row] !== presentLevel) {
        valueOffsets[row + 1] = output;
        continue;
      }
      const byte = row >>> 3;
      nullBitmap[byte] = requiredValue(nullBitmap[byte], 'delta validity') |
        (1 << (row & 7));
    }
    const length = requiredValue(lengths[index], 'delta suffix length');
    const start = output;
    if (starts) {
      // A prefix references the previous non-null value, even across nulls.
      const prefix = requiredValue(starts[index], 'delta prefix length');
      if (prefix) {
        data.copyWithin(output, previous, previous + prefix);
        output += prefix;
      }
      if (length <= 32) {
        for (let i = 0; i < length; i++) {
          data[output + i] = requiredValue(
            cursor.bytes[cursor.offset + i], 'delta suffix byte',
          );
        }
        cursor.offset += length;
      } else {
        data.set(cursor.take(length), output);
      }
    }
    output += length;
    if (!ascii) {
      // A prefix can split a code point. Validate each reconstructed string.
      const value = data.subarray(start, output);
      if (!isUtf8(value)) {
        parquetUtf8Value(value);
      }
    }
    previous = start;
    valueOffsets[row + 1] = output;
    index++;
  }
  return {
    length: count, nullCount, valueOffsets, data,
    ...(nullBitmap && { nullBitmap }),
  };
}

function readAsciiDeltaValues(
  cursor: ParquetReadCursor,
  bytes: Uint8Array,
  { starts, lengths }: DeltaByteLayout,
): string[] {
  const suffixes = Buffer.from(
    bytes.buffer, bytes.byteOffset, bytes.byteLength,
  ).toString('latin1');
  const values = new Array<string>(lengths.length);
  let previous = '';
  let offset = 0;
  for (let index = 0; index < lengths.length; index++) {
    const prefix = starts ? requiredValue(
      starts[index],
      "readAsciiDeltaValues starts element",
    ) : 0;
    const length = requiredValue(
      lengths[index],
      "readAsciiDeltaValues lengths value",
    );
    const end = offset + length;
    const suffix = suffixes.slice(offset, end);
    values[index] = previous = prefix
      ? previous.slice(0, prefix) + suffix
      : suffix;
    offset = end;
  }
  cursor.offset += offset;
  return values;
}
