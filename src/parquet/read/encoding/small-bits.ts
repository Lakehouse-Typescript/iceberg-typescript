import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';

function byteWords(width: 1 | 2): Uint32Array {
  const table = new Uint32Array(1 << (4 * width));
  const mask = (1 << width) - 1;
  for (let word = 0; word < table.length; word++) {
    let expanded = 0;
    for (let entry = 0; entry < 4; entry++) {
      expanded |= ((word >>> (entry * width)) & mask) << (entry * 8);
    }
    table[word] = expanded;
  }
  return table;
}

let oneBitWords: Uint32Array | undefined;
let twoBitWords: Uint32Array | undefined;

export function unpackParquetSmallBits(
  bytes: Uint8Array,
  width: 1 | 2,
  output: Uint8Array,
  start: number,
  count: number,
): void {
  const view = new DataView(output.buffer, output.byteOffset + start, count);
  let index = 0;
  let input = 0;
  if (width === 1) {
    const words = (oneBitWords ??= byteWords(1));
    for (; index + 8 <= count; index += 8) {
      const value = requiredValue(
        bytes[input++],
        "unpackParquetSmallBits bytes byte",
      );
      view.setUint32(index, requiredValue(
        words[value & 15],
        "unpackParquetSmallBits words word",
      ), true);
      view.setUint32(index + 4, requiredValue(
        words[value >>> 4],
        "unpackParquetSmallBits words word",
      ), true);
    }
  } else {
    const words = (twoBitWords ??= byteWords(2));
    for (; index + 4 <= count; index += 4) {
      view.setUint32(index, requiredValue(
        words[requiredValue(
        bytes[input++],
        "unpackParquetSmallBits bytes byte",
        )],
        "unpackParquetSmallBits words word",
      ), true);
    }
  }
  const mask = (1 << width) - 1;
  for (let shift = 0; index < count; index++, shift += width) {
    output[start + index] = (requiredValue(
      bytes[input],
      "unpackParquetSmallBits bytes byte",
    ) >>> shift) & mask;
  }
}

export function unpackParquetTenBits(
  view: DataView,
  output: Uint8Array | Uint16Array | Uint32Array,
  start: number,
  count: number,
): void {
  let index = 0;
  let byte = 0;
  for (; index + 4 <= count; index += 4, byte += 5) {
    const word = view.getUint32(byte, true);
    const at = start + index;
    output[at] = word & 1023;
    output[at + 1] = (word >>> 10) & 1023;
    output[at + 2] = (word >>> 20) & 1023;
    output[at + 3] = (word >>> 30) | (view.getUint8(byte + 4) << 2);
  }
  for (let bit = 0; index < count; index++, bit += 10) {
    const word = view.getUint16(byte + (bit >>> 3), true);
    output[start + index] = (word >>> (bit & 7)) & 1023;
  }
}

export function gatherParquetTenBitDictionary(
  packed: Uint8Array,
  count: number,
  dictionary: Int32Array,
): Int32Array {
  const view = new DataView(
    packed.buffer, packed.byteOffset, packed.byteLength,
  );
  const values = new Int32Array(count);
  const size = dictionary.length;
  let index = 0;
  let byte = 0;
  if (size === 1024) {
    for (; index + 4 <= count; index += 4, byte += 5) {
      const word = view.getUint32(byte, true);
      const first = word & 1023;
      const second = (word >>> 10) & 1023;
      const third = (word >>> 20) & 1023;
      const fourth = (word >>> 30) | (view.getUint8(byte + 4) << 2);
      const firstValue = dictionary[first];
      const secondValue = dictionary[second];
      const thirdValue = dictionary[third];
      const fourthValue = dictionary[fourth];
      if (
        firstValue === undefined || secondValue === undefined ||
        thirdValue === undefined || fourthValue === undefined
      ) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid Parquet dictionary index',
        );
      }
      values[index] = firstValue;
      values[index + 1] = secondValue;
      values[index + 2] = thirdValue;
      values[index + 3] = fourthValue;
    }
    for (let bit = 0; index < count; index++, bit += 10) {
      const word = view.getUint16(byte + (bit >>> 3), true);
      const entry = (word >>> (bit & 7)) & 1023;
      const value = dictionary[entry];
      if (value === undefined) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid Parquet dictionary index',
        );
      }
      values[index] = value;
    }
    return values;
  }
  for (; index + 4 <= count; index += 4, byte += 5) {
    const word = view.getUint32(byte, true);
    const first = word & 1023;
    const second = (word >>> 10) & 1023;
    const third = (word >>> 20) & 1023;
    const fourth = (word >>> 30) | (view.getUint8(byte + 4) << 2);
    if (Math.max(first, second, third, fourth) >= size) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Invalid Parquet dictionary index',
      );
    }
    const firstValue = dictionary[first];
    const secondValue = dictionary[second];
    const thirdValue = dictionary[third];
    const fourthValue = dictionary[fourth];
    if (
      firstValue === undefined || secondValue === undefined ||
      thirdValue === undefined || fourthValue === undefined
    ) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Invalid Parquet dictionary index',
      );
    }
    values[index] = firstValue;
    values[index + 1] = secondValue;
    values[index + 2] = thirdValue;
    values[index + 3] = fourthValue;
  }
  for (let bit = 0; index < count; index++, bit += 10) {
    const word = view.getUint16(byte + (bit >>> 3), true);
    const entry = (word >>> (bit & 7)) & 1023;
    if (entry >= size) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Invalid Parquet dictionary index',
      );
    }
    const value = dictionary[entry];
    if (value === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA', 'Invalid Parquet dictionary index',
      );
    }
    values[index] = value;
  }
  return values;
}
