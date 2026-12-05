import { requiredValue } from '../../../required-value.js';
import {
  readWideInt64Deltas, writeConstantInt64, writePackedInt64,
} from './delta-int64-words.js';
import { IcebergError } from '../../../errors.js';
import { isAscii } from 'node:buffer';
import { maxDecodedPageBytes } from '../../format.js';
import { ParquetReadCursor } from '../file/cursor.js';
import { unpackParquetSmallBits, unpackParquetTenBits } from './small-bits.js';

type NumberArray = Uint8Array | Uint16Array | Uint32Array;

function unpackThreeBits(
  bytes: Uint8Array,
  output: NumberArray,
  start: number,
  count: number,
): void {
  let index = 0;
  let byte = 0;
  for (; index + 8 <= count; index += 8, byte += 3) {
    const word = (bytes[byte] ?? 0) |
      ((bytes[byte + 1] ?? 0) << 8) | ((bytes[byte + 2] ?? 0) << 16);
    const at = start + index;
    output[at] = word & 7;
    output[at + 1] = (word >>> 3) & 7;
    output[at + 2] = (word >>> 6) & 7;
    output[at + 3] = (word >>> 9) & 7;
    output[at + 4] = (word >>> 12) & 7;
    output[at + 5] = (word >>> 15) & 7;
    output[at + 6] = (word >>> 18) & 7;
    output[at + 7] = word >>> 21;
  }
  const tail = (bytes[byte] ?? 0) |
    ((bytes[byte + 1] ?? 0) << 8) | ((bytes[byte + 2] ?? 0) << 16);
  for (let shift = 0; index < count; index++, shift += 3) {
    output[start + index] = (tail >>> shift) & 7;
  }
}

function unpackWideBits(
  bytes: Uint8Array,
  width: number,
  output: NumberArray,
  start: number,
  count: number,
  mask: number,
): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (width === 10) {
    unpackParquetTenBits(view, output, start, count);
    return;
  }
  // These widths fit in two bytes at each possible alignment.
  if (width === 12 || width === 16) {
    for (let index = 0, bit = 0; index < count; index++, bit += width) {
      const byte = Math.floor(bit / 8);
      output[start + index] = (view.getUint16(byte, true) >>> (bit & 7)) & mask;
    }
    return;
  }
  if (width <= 24) {
    const lastWord = Math.ceil(((bytes.length - 3) * 8) / width);
    const bulk = Math.min(count, lastWord);
    let index = 0;
    let bit = 0;
    for (; index < bulk; index++, bit += width) {
      const word = view.getUint32(Math.floor(bit / 8), true);
      output[start + index] = (word >>> (bit & 7)) & mask;
    }
    for (; index < count; index++, bit += width) {
      const at = Math.floor(bit / 8);
      const word = (bytes[at] ?? 0) | ((bytes[at + 1] ?? 0) << 8) |
        ((bytes[at + 2] ?? 0) << 16) | ((bytes[at + 3] ?? 0) << 24);
      output[start + index] = (word >>> (bit & 7)) & mask;
    }
    return;
  }
  for (let index = 0; index < count; index++) {
    const bit = index * width;
    const offset = Math.floor(bit / 8);
    const shift = bit % 8;
    const word = view.getUint32(offset, true);
    const high =
      shift + width > 32 ? view.getUint8(offset + 4) << (32 - shift) : 0;
    output[start + index] = ((word >>> shift) | high) & mask;
  }
}

export function unpackParquetBits32(
  bytes: Uint8Array,
  width: number,
  output: NumberArray,
  start: number,
  count: number,
): void {
  if (Math.ceil((count * width) / 8) > bytes.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Truncated Parquet bit-packed values',
    );
  }
  if (width === 0) {
    output.fill(0, start, start + count);
    return;
  }
  if (width === 8) {
    output.set(bytes.subarray(0, count), start);
    return;
  }
  if (
    (width === 1 || width === 2) &&
    count >= 128 && output instanceof Uint8Array &&
    start >= 0 && start + count <= output.length &&
    bytes.buffer !== output.buffer
  ) {
    unpackParquetSmallBits(bytes, width, output, start, count);
    return;
  }
  const mask = 0xffff_ffff >>> (32 - width);
  if (width === 1 || width === 2 || width === 4) {
    for (let index = 0, bit = 0; index < count; index++, bit += width) {
      const byte = requiredValue(
        bytes[bit >>> 3],
        "unpackParquetBits32 bytes byte",
      );
      output[start + index] = (byte >>> (bit & 7)) & mask;
    }
    return;
  }
  if (width === 3) {
    unpackThreeBits(bytes, output, start, count);
    return;
  }
  unpackWideBits(bytes, width, output, start, count, mask);
}

export function readParquetHybrid(
  bytes: Uint8Array,
  width: number,
  output: NumberArray,
): void {
  if (!Number.isInteger(width) || width < 0 || width > 32) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet bit width');
  }
  const cursor = new ParquetReadCursor(bytes);
  let index = 0;
  while (index < output.length) {
    const header = cursor.unsigned();
    const runs = header >>> 1;
    if (!runs) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet hybrid run');
    }
    if (header & 1) {
      const runLength = runs * 8;
      if (runLength > 0x7fff_ffff) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet bit-packed run length',
        );
      }
      // DuckDB pads the final group to a full block. Consume it, then decode
      // only the declared values.
      const count = Math.min(runLength, output.length - index);
      unpackParquetBits32(
        cursor.take(runs * width),
        width,
        output,
        index,
        count,
      );
      index += count;
    } else {
      if (runs > output.length - index) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet RLE run length',
        );
      }
      let value = 0;
      for (let shift = 0; shift < width; shift += 8) {
        value |= cursor.byte() << shift;
      }
      if (width < 32 && value >>> width !== 0) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet RLE value');
      }
      output.fill(value, index, index + runs);
      index += runs;
    }
  }
  if (cursor.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing Parquet hybrid data',
    );
  }
}

function readDeltaHeader(cursor: ParquetReadCursor, count: number) {
  const block = cursor.unsigned();
  const miniBlocks = cursor.unsigned();
  const size = block / miniBlocks;
  if (
    !block ||
    block % 128 ||
    !miniBlocks ||
    !Number.isInteger(size) ||
    size % 32 ||
    cursor.unsigned() !== count
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet delta header');
  }
  return { miniBlocks, size };
}

function readInt32DeltaMiniBlock(
  view: DataView, offset: number, width: number, values: Int32Array,
  start: number, end: number, minimum: number, previous: number,
): number {
  const mask = 0xffff_ffff >>> (32 - width);
  // Padding makes each miniblock an exact number of 32-bit words.
  let word = 0;
  let bits = 0;
  for (let index = start; index < end; index++) {
    let delta: number;
    if (bits < width) {
      const next = view.getUint32(offset, true);
      offset += 4;
      delta = (word | (next << bits)) & mask;
      const consumed = width - bits;
      bits = 32 - consumed;
      word = bits ? next >>> consumed : 0;
    } else {
      delta = word & mask;
      word >>>= width;
      bits -= width;
    }
    values[index] = previous = (previous + minimum + delta) | 0;
  }
  return previous;
}

function writeUnitDeltaBlock(
  values: Int32Array,
  start: number,
  end: number,
  keep: number,
  previous: number,
): number {
  const visible = Math.min(keep, end);
  const first = previous + 1;
  for (let index = start; index < visible; index++) {
    values[index] = (first + index - start) | 0;
  }
  return visible > start
    ? (first + visible - start - 1) | 0
    : previous;
}

export function readParquetDeltaInt32(
  cursor: ParquetReadCursor,
  count: number,
  keep = count,
): Int32Array {
  const { miniBlocks, size } = readDeltaHeader(cursor, count);
  const values = new Int32Array(keep);
  let previous = cursor.signed();
  if (!count) {
    return values;
  }
  values[0] = previous;
  const { buffer, byteOffset, byteLength } = cursor.bytes;
  const view = new DataView(buffer, byteOffset, byteLength);
  let index = 1;
  while (index < count) {
    const minimum = cursor.signed();
    if (miniBlocks === 4) {
      const widths = cursor.offset;
      if (cursor.uint32() === 0) {
        const end = Math.min(count, index + 4 * size);
        if (minimum === 1) {
          previous = writeUnitDeltaBlock(
            values, index, end, keep, previous,
          );
          index = end;
          continue;
        }
        for (; index < Math.min(keep, end); index++) {
          values[index] = previous = (previous + minimum) | 0;
        }
        index = end;
        continue;
      }
      cursor.offset = widths;
    }
    const widths = cursor.skip(miniBlocks);
    for (let mini = 0; mini < miniBlocks && index < count; mini++) {
      const width = requiredValue(
        cursor.bytes[widths + mini],
        "readParquetDeltaInt32 bytes byte",
      );
      if (width > 32) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet INT32 delta width',
        );
      }
      const length = Math.min(size, count - index);
      const visible = Math.min(length, Math.max(0, keep - index));
      if (width) {
        const offset = cursor.skip((size * width) / 8);
        if (visible) {
          previous = readInt32DeltaMiniBlock(
            view, offset, width, values, index, index + visible,
            minimum, previous,
          );
        }
      } else {
        for (let entry = index; entry < index + visible; entry++) {
          values[entry] = previous = (previous + minimum) | 0;
        }
      }
      index += length;
    }
  }
  return values;
}

export function readParquetDeltaInt64(
  cursor: ParquetReadCursor,
  count: number,
): BigInt64Array {
  const { miniBlocks, size } = readDeltaHeader(cursor, count);
  const values = new BigInt64Array(count);
  const first = cursor.long();
  if (!count) {
    return values;
  }
  values[0] = first;
  const words = new Uint32Array(values.buffer);
  let deltas: Uint32Array | undefined;
  let index = 1;
  while (index < count) {
    const minimum = cursor.long();
    const widths = cursor.take(miniBlocks);
    const minimumLow = Number(BigInt.asUintN(32, minimum));
    const minimumHigh = Number(BigInt.asUintN(32, minimum >> 32n));
    if (widths.every((width) => width === 0)) {
      const end = Math.min(count, index + size * miniBlocks);
      writeConstantInt64(values, words, index, end, minimumLow, minimumHigh);
      index = end;
      continue;
    }
    for (const width of widths) {
      if (index === count) {
        break;
      }
      if (width > 64) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet INT64 delta width',
        );
      }
      const length = Math.min(size, count - index);
      const end = index + length;
      if (width === 0) {
        writeConstantInt64(values, words, index, end, minimumLow, minimumHigh);
      } else {
        const data = cursor.take((size * width) / 8);
        if (width <= 32 && size <= 4096) {
          deltas ??= new Uint32Array(Math.min(size, count - 1));
          unpackParquetBits32(data, width, deltas, 0, length);
          writePackedInt64(
            words, index, length, minimumLow, minimumHigh, deltas,
          );
        } else {
          readWideInt64Deltas(data, width, values, index, length, minimum);
        }
      }
      index = end;
    }
  }
  return values;
}

export function validateDeltaByteLengths(
  prefixes: Int32Array | undefined,
  lengths: Int32Array,
  suffixBytes: number,
  limit = maxDecodedPageBytes,
): void {
  let previous = 0;
  let decoded = 0;
  for (let index = 0; index < lengths.length; index++) {
    const prefix = prefixes ? requiredValue(
      prefixes[index],
      "validateDeltaByteLengths prefixes element",
    ) : 0;
    const suffix = requiredValue(
      lengths[index],
      "validateDeltaByteLengths lengths value",
    );
    if (prefix < 0 || prefix > previous) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet delta prefix length',
      );
    }
    if (suffix < 0 || suffix > suffixBytes) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet value length');
    }
    suffixBytes -= suffix;
    previous = prefix + suffix;
    decoded += previous;
    if (decoded > limit) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Parquet delta page exceeds the decoded byte limit',
      );
    }
  }
}

export function readParquetDeltaBytes(
  cursor: ParquetReadCursor,
  count: number,
  prefixes: boolean,
): Uint8Array[];
export function readParquetDeltaBytes(
  cursor: ParquetReadCursor,
  count: number,
  prefixes: boolean,
  tryAscii: true,
): Uint8Array[] | string[];
export function readParquetDeltaBytes(
  cursor: ParquetReadCursor,
  count: number,
  prefixes: boolean,
  tryAscii = false,
): Uint8Array[] | string[] {
  const starts = prefixes ? readParquetDeltaInt32(cursor, count) : undefined;
  const lengths = readParquetDeltaInt32(cursor, count);
  validateDeltaByteLengths(starts, lengths, cursor.remaining);
  if (tryAscii) {
    const suffixes = cursor.bytes.subarray(cursor.offset);
    if (isAscii(suffixes)) {
      return readAsciiDeltaValues(
        cursor,
        Buffer.from(
          suffixes.buffer,
          suffixes.byteOffset,
          suffixes.byteLength,
        ).toString('latin1'),
        starts,
        lengths,
      );
    }
  }
  return readDeltaValues(cursor, starts, lengths);
}

function readAsciiDeltaValues(
  cursor: ParquetReadCursor,
  suffixes: string,
  starts: Int32Array | undefined,
  lengths: Int32Array,
): string[] {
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

function readDeltaValues(
  cursor: ParquetReadCursor,
  starts: Int32Array | undefined,
  lengths: Int32Array,
): Uint8Array[] {
  const count = lengths.length;
  const values = new Array<Uint8Array>(count);
  let previous: Uint8Array | undefined;
  for (let index = 0; index < count; index++) {
    const length = starts ? requiredValue(
      starts[index],
      "readDeltaValues starts element",
    ) : 0;
    const suffix = cursor.take(requiredValue(
      lengths[index],
      "readDeltaValues lengths value",
    ));
    if (length && previous) {
      const value = new Uint8Array(length + suffix.length);
      value.set(previous.subarray(0, length));
      value.set(suffix, length);
      values[index] = previous = value;
    } else {
      values[index] = previous = suffix;
    }
  }
  return values;
}
