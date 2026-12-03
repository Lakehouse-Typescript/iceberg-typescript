import { withIcebergErrorCode } from '../errors.js';
import { string } from '../metadata/schema/values.js';
import { utf8Length } from '../values/utf8-length.js';
import { bytesPerMebibyte } from '../units/bytes.js';
import { requiredIndexedValue } from '../required-value.js';

function utf8ValueAt<T>(
  values: ArrayLike<T>, index: number, context: string,
): NonNullable<T> {
  return requiredIndexedValue(values, index, `UTF-8 ${context}`);
}

export interface PackedUtf8 {
  length: number;
  nullCount: number;
  nullBitmap?: Uint8Array;
  valueOffsets: Int32Array;
  data: Uint8Array;
}

export function validity(values: readonly unknown[]) {
  const length = values.length;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  for (let index = 0; index < length; index++) {
    if (values[index] != null) {
      continue;
    }
    if (!nullBitmap) {
      nullBitmap = new Uint8Array(Math.ceil(length / 8)).fill(0xff);
      if (length % 8) {
        nullBitmap[nullBitmap.length - 1] = (1 << (length % 8)) - 1;
      }
    }
    const byte = index >>> 3;
    nullBitmap[byte] =
      utf8ValueAt(nullBitmap, byte, 'validity bitmap byte') &
      ~(1 << (index & 7));
    nullCount++;
  }
  return { length, nullCount, ...(nullBitmap && { nullBitmap }) };
}

export function writeOffset(
  offsets: Int32Array,
  index: number,
  value: number,
): void {
  if (value > 0x7fffffff) {
    throw withIcebergErrorCode(
      new RangeError('Arrow column offsets exceed the signed 32-bit range'),
      'DATA_SIZE_LIMIT',
    );
  }
  offsets[index] = value;
}

const utf8Encoder = new TextEncoder();

export function packUtf8(values: readonly unknown[], name: string): PackedUtf8;
export function packUtf8(
  values: readonly unknown[],
  name: string,
  budget: number,
): PackedUtf8 | undefined;
export function packUtf8(
  values: readonly unknown[],
  name: string,
  budget = Infinity,
): PackedUtf8 | undefined {
  const offsetBytes = (values.length + 1) * Int32Array.BYTES_PER_ELEMENT;
  if (offsetBytes > budget) {
    return;
  }
  const shape = validity(values);
  const dataBudget = budget - offsetBytes - (shape.nullBitmap?.byteLength ?? 0);
  if (dataBudget < 0) {
    return;
  }
  const valueOffsets = new Int32Array(values.length + 1);
  const strings = new Array<string>(values.length);
  let units = 0;
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (value != null) {
      const text = string(value, name);
      strings[index] = text;
      units += text.length;
      if (units > dataBudget) {
        return;
      }
    }
    writeOffset(valueOffsets, index + 1, units);
  }
  // Bound the temporary string for batches with large values.
  const joined =
    units <= 4 * bytesPerMebibyte
      ? utf8Encoder.encode(strings.join(''))
      : undefined;
  if (joined?.length === units) {
    return { ...shape, valueOffsets, data: joined };
  }

  let size = 0;
  for (let index = 0; index < strings.length; index++) {
    const value = strings[index];
    if (value !== undefined) {
      size += utf8Length(value);
    }
    if (size > dataBudget) {
      return;
    }
    writeOffset(valueOffsets, index + 1, size);
  }
  // Pairing unmatched surrogates across values would shorten the joined bytes.
  if (joined?.length === size) {
    return { ...shape, valueOffsets, data: joined };
  }

  const data = Buffer.alloc(size);
  for (let index = 0; index < strings.length; index++) {
    const value = strings[index];
    const start = utf8ValueAt(valueOffsets, index, 'value offset');
    const end = utf8ValueAt(valueOffsets, index + 1, 'value offset');
    if (value && start < end) {
      data.write(value, start, end - start, 'utf8');
    }
  }
  return { ...shape, valueOffsets, data };
}

export function unpackUtf8({
  length,
  nullBitmap,
  valueOffsets,
  data,
}: PackedUtf8): (string | null)[] {
  const values = new Array<string | null>(length);
  const bytes = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  for (let row = 0; row < length; row++) {
    const present = !nullBitmap ||
      (utf8ValueAt(nullBitmap, row >>> 3, 'validity bitmap byte') &
        (1 << (row & 7))) !== 0;
    values[row] = present
      ? bytes.toString(
        'utf8',
        utf8ValueAt(valueOffsets, row, 'value offset'),
        utf8ValueAt(valueOffsets, row + 1, 'value offset'),
      )
      : null;
  }
  return values;
}

export {
  deferredUtf8Backing,
  retainedUtf8Bytes,
  packUtf8Dictionary,
  copyUtf8Spans,
} from './packed-utf8-dictionary.js';
export type { PackedDictionaryIndexes, Utf8Span }
  from './packed-utf8-dictionary.js';
