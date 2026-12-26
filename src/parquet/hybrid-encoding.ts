import { requiredValue } from '../required-value.js';
import { littleEndian } from './format.js';
import type { DecodedArray } from './types.js';
import type { ByteWriter as Writer } from './write/pages/byte-writer.js';

/**
 * Writes the Parquet RLE/bit-packed hybrid payload, without a length prefix.
 */
export function writeRleBitPackedHybrid(
  writer: Writer,
  values: DecodedArray,
  width: number,
): number {
  return writeRleBitPackedHybridRange(writer, values, width, 0, values.length);
}

export function writeLengthPrefixedRle(
  writer: Writer,
  values: DecodedArray,
  width: number,
  start = 0,
  end = values.length,
): void {
  const offset = writer.offset;
  writer.appendUint32(0);
  const length = writeRleBitPackedHybridRange(
    writer, values, width, start, end,
  );
  writer.view.setUint32(offset, length, true);
}

export function writeRleBitPackedHybridRange(
  writer: Writer,
  values: DecodedArray,
  width: number,
  from: number,
  to: number,
): number {
  const start = writer.offset;
  let packedStart = from;
  let groups = 0;
  let index = from;
  while (index < to) {
    const value = values[index];
    let end = index + 1;
    while (end < to && values[end] === value) {
      end++;
    }
    const repeats = end - index;
    if (repeats >= 8) {
      if (groups) {
        writePackedGroups(writer, values, packedStart, groups, width, to);
      }
      groups = 0;
      writer.appendVarInt(repeats * 2);
      const bits = Number(value);
      for (let written = 0; written < width; written += 8) {
        writer.appendUint8(bits >>> written);
      }
      index = end;
    } else {
      if (!groups) {
        packedStart = index;
      }
      groups++;
      index += 8;
    }
  }
  if (groups) {
    writePackedGroups(writer, values, packedStart, groups, width, to);
  }
  return writer.offset - start;
}

function writePackedGroups(
  writer: Writer,
  values: DecodedArray,
  start: number,
  groups: number,
  width: number,
  end: number,
): void {
  writer.appendVarInt(groups * 2 + 1);
  if (!width) {
    return;
  }

  const size = groups * width;
  writer.ensure(size);
  const bytes = new Uint8Array(writer.buffer, writer.offset, size);
  const stop = Math.min(start + groups * 8, end);
  if (width === 1) {
    packOneBit(bytes, values, start, stop);
  } else if (width === 3 && values instanceof Int32Array) {
    packThreeBits(bytes, values, start, stop);
  } else {
    packUnsigned32(bytes, values, start, stop, width);
  }
  writer.offset += size;
}

function packThreeBits(
  bytes: Uint8Array, values: Int32Array, start: number, end: number,
): void {
  let index = start;
  let offset = 0;
  for (; index + 8 <= end; index += 8) {
    const word = requiredValue(values[index], "packThreeBits values element") |
      (requiredValue(
        values[index + 1],
        "packThreeBits values element",
      ) << 3) | (requiredValue(
        values[index + 2],
        "packThreeBits values element",
      ) << 6) |
      (requiredValue(
        values[index + 3],
        "packThreeBits values element",
      ) << 9) | (requiredValue(
        values[index + 4],
        "packThreeBits values element",
      ) << 12) |
      (requiredValue(
        values[index + 5],
        "packThreeBits values element",
      ) << 15) | (requiredValue(
        values[index + 6],
        "packThreeBits values element",
      ) << 18) |
      (requiredValue(values[index + 7], "packThreeBits values element") << 21);
    bytes[offset++] = word;
    bytes[offset++] = word >>> 8;
    bytes[offset++] = word >>> 16;
  }
  packUnsigned32(bytes.subarray(offset), values, index, end, 3);
}

export function packOneBit(
  bytes: Uint8Array,
  values: DecodedArray,
  start: number,
  end: number,
): void {
  let index = start;
  let offset = 0;
  for (; index + 8 <= end; index += 8) {
    bytes[offset++] =
      Number(values[index]) |
      (Number(values[index + 1]) << 1) |
      (Number(values[index + 2]) << 2) |
      (Number(values[index + 3]) << 3) |
      (Number(values[index + 4]) << 4) |
      (Number(values[index + 5]) << 5) |
      (Number(values[index + 6]) << 6) |
      (Number(values[index + 7]) << 7);
  }
  if (index < end) {
    let trailing = 0;
    for (let bit = 0; index < end; index++, bit++) {
      trailing |= Number(values[index]) << bit;
    }
    bytes[offset++] = trailing;
  }
  bytes.fill(0, offset);
}

/** Packs unsigned values least-significant bit first, with zero padding. */
export function packUnsigned32(
  bytes: Uint8Array,
  values: DecodedArray,
  start: number,
  end: number,
  width: number,
): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  let word = 0;
  let used = 0;
  for (let index = start; index < end; index++) {
    const value = Number(values[index]);
    word |= value << used;
    const bits = used + width;
    if (bits < 32) {
      used = bits;
    } else {
      view.setUint32(offset, word, true);
      offset += 4;
      // Keep the high bits of a value that straddles two words.
      word = used ? value >>> (32 - used) : 0;
      used = bits - 32;
    }
  }
  for (; used > 0; used -= 8) {
    bytes[offset++] = word;
    word >>>= 8;
  }
  bytes.fill(0, offset);
}

export function packUnsigned64(
  bytes: Uint8Array,
  values: BigUint64Array,
  start: number,
  end: number,
  width: number,
): void {
  if (width === 64 && littleEndian) {
    const length = (end - start) * 8;
    bytes.set(new Uint8Array(
      values.buffer, values.byteOffset + start * 8, length,
    ));
    bytes.fill(0, length);
    return;
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  let word = 0n;
  let used = 0;
  for (let index = start; index < end; index++) {
    const value = requiredValue(values[index], 'packed INT64 value');
    word |= value << BigInt(used);
    const bits = used + width;
    if (bits < 64) {
      used = bits;
    } else {
      view.setBigUint64(offset, word, true);
      offset += 8;
      word >>= 64n;
      used = bits - 64;
    }
  }
  for (; used > 0; used -= 8) {
    bytes[offset++] = Number(word & 0xffn);
    word >>= 8n;
  }
  bytes.fill(0, offset);
}
