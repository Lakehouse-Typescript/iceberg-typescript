import { IcebergError } from '../errors.js';
import { requiredValue } from '../required-value.js';
import { checkReadLimit, type ReadLimits } from '../io/read/limits.js';
const lz4FrameMagic = 0x184d2204;
const blockSize = 1 << 16;
const xxhashPrime1 = 0x9e3779b1;
const xxhashPrime2 = 0x85ebca77;
const xxhashPrime3 = 0xc2b2ae3d;
const xxhashPrime4 = 0x27d4eb2f;
const xxhashPrime5 = 0x165667b1;

function rotate(value: number, bits: number): number {
  return (value << bits) | (value >>> (32 - bits));
}

function hashLane(lane: number, word: number): number {
  return Math.imul(
    rotate(lane + Math.imul(word, xxhashPrime2), 13),
    xxhashPrime1,
  );
}

function xxhash32(input: Buffer): number {
  let offset = 0;
  let hash: number = xxhashPrime5;
  if (input.length >= 16) {
    let lane1 = xxhashPrime1 + xxhashPrime2;
    let lane2 = xxhashPrime2;
    let lane3 = 0;
    let lane4 = -xxhashPrime1;
    do {
      lane1 = hashLane(lane1, input.readUInt32LE(offset));
      lane2 = hashLane(lane2, input.readUInt32LE(offset + 4));
      lane3 = hashLane(lane3, input.readUInt32LE(offset + 8));
      lane4 = hashLane(lane4, input.readUInt32LE(offset + 12));
      offset += 16;
    } while (input.length - offset >= 16);
    hash =
      rotate(lane1, 1) +
      rotate(lane2, 7) +
      rotate(lane3, 12) +
      rotate(lane4, 18);
  }
  hash += input.length;
  while (input.length - offset >= 4) {
    hash = Math.imul(
      rotate(hash + Math.imul(input.readUInt32LE(offset), xxhashPrime3), 17),
      xxhashPrime4,
    );
    offset += 4;
  }
  while (offset < input.length) {
    hash = Math.imul(
      rotate(hash + Math.imul(input.readUInt8(offset++), xxhashPrime5), 11),
      xxhashPrime1,
    );
  }
  hash = Math.imul(hash ^ (hash >>> 15), xxhashPrime2);
  hash = Math.imul(hash ^ (hash >>> 13), xxhashPrime3);
  return (hash ^ (hash >>> 16)) >>> 0;
}

function blockInto(
  input: Buffer,
  output: Buffer,
  start: number,
  limit: number,
  dictionaryStart: number,
): number {
  let cursor = 0;
  let position = start;
  const byte = (): number => {
    const value = input[cursor++];
    if (value === undefined) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated LZ4 block');
    }
    return value;
  };
  const size = (value: number): number => {
    if (value < 15) {
      return value;
    }
    let part: number;
    do {
      part = byte();
      value += part;
      if (value > limit - start) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'LZ4 block exceeds its decoded size limit',
        );
      }
    } while (part === 255);
    return value;
  };
  while (cursor < input.length) {
    const token = byte();
    const literals = size(token >>> 4);
    if (literals > input.length - cursor) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 literals');
    }
    checkReadLimit(position + literals, limit, 'LZ4 decoded block size');
    input.copy(output, position, cursor, cursor + literals);
    cursor += literals;
    position += literals;
    if (cursor === input.length) {
      break;
    }
    const distance = byte() | (byte() << 8);
    const match = size(token & 15) + 4;
    if (distance === 0 || position - distance < dictionaryStart) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 match');
    }
    checkReadLimit(position + match, limit, 'LZ4 decoded block size');
    const from = position - distance;
    const end = position + match;
    while (position < end) {
      // Bytes produced by an overlapping match are available for the rest of
      // that match.
      const count = Math.min(position - from, end - position);
      output.copy(output, position, from, from + count);
      position += count;
    }
  }
  return position;
}

export function lz4BlockInto(
  input: Buffer,
  output: Buffer,
  limit: number,
): number {
  return blockInto(input, output, 0, Math.min(limit, output.length), 0);
}

export function lz4Block(input: Buffer, limit: number): Buffer {
  const output = Buffer.allocUnsafe(limit);
  return output.subarray(0, lz4BlockInto(input, output, limit));
}

export function decodeLz4Frame(
  input: Buffer,
  limit: number,
  resource = 'LZ4 decoded size',
  limitName?: keyof ReadLimits,
): Buffer {
  let cursor = 0;
  const take = (length: number): Buffer => {
    if (length > input.length - cursor) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated LZ4 frame');
    }
    const bytes = input.subarray(cursor, cursor + length);
    cursor += length;
    return bytes;
  };
  if (take(4).readUInt32LE() !== lz4FrameMagic) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 frame magic');
  }
  const frameDescriptor = take(2);
  const flags = frameDescriptor.readUInt8(0);
  const descriptor = frameDescriptor.readUInt8(1);
  if ((flags & 0xc0) !== 0x40 || flags & 0x02 || descriptor & 0x8f) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 frame descriptor');
  }
  if (!(flags & 0x08)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'LZ4 frame is missing its content size',
    );
  }
  if (flags & 0x01) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'LZ4 frame requires an external dictionary',
    );
  }
  const size = take(8).readBigUInt64LE();
  const checksum = (xxhash32(input.subarray(4, cursor)) >>> 8) & 255;
  if (take(1)[0] !== checksum) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 header checksum');
  }
  const code = descriptor >>> 4;
  if (code < 4) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 frame size');
  }
  checkReadLimit(size, limit, resource, 'bytes', limitName);
  const blockLimit = 1 << (8 + code * 2);
  const output = Buffer.allocUnsafe(Number(size));
  let position = 0;
  for (;;) {
    const header = take(4).readUInt32LE();
    if (header === 0) {
      break;
    }
    const length = header & 0x7fff_ffff;
    if (length > blockLimit) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 frame block length');
    }
    const block = take(length);
    if (flags & 0x10 && take(4).readUInt32LE() !== xxhash32(block)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 block checksum');
    }
    if (header >>> 31) {
      if (length > output.length - position) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'LZ4 block exceeds its content size',
        );
      }
      block.copy(output, position);
      position += length;
    } else {
      position = blockInto(
        block,
        output,
        position,
        Math.min(output.length, position + blockLimit),
        flags & 0x20 ? position : Math.max(0, position - 65535),
      );
    }
  }
  if (flags & 0x04 && take(4).readUInt32LE() !== xxhash32(output)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 content checksum');
  }
  if (position !== output.length || cursor !== input.length) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid LZ4 frame content length');
  }
  return output;
}

function compressBlock(input: Buffer, latest: Int32Array): Buffer {
  latest.fill(-1);
  const output = Buffer.allocUnsafe(
    input.length + Math.ceil(input.length / 255) + 16,
  );
  let position = 0;
  let anchor = 0;
  let cursor = 0;
  const size = (remaining: number): void => {
    if (remaining < 0) {
      return;
    }
    while (remaining >= 255) {
      output[cursor++] = 255;
      remaining -= 255;
    }
    output[cursor++] = remaining;
  };
  const sequence = (end: number, match = 0, distance = 0): void => {
    const literals = end - anchor;
    output[cursor++] = (Math.min(literals, 15) << 4) | Math.min(match, 15);
    size(literals - 15);
    input.copy(output, cursor, anchor, end);
    cursor += literals;
    if (distance) {
      output.writeUInt16LE(distance, cursor);
      cursor += 2;
      size(match - 15);
    }
  };
  while (position <= input.length - 12) {
    const word = input.readUInt32LE(position);
    const slot = Math.imul(word, xxhashPrime1) >>> 16;
    const previous = requiredValue(
      latest[slot],
      `LZ4 hash-table slot ${slot}`,
    );
    latest[slot] = position;
    if (
      previous < 0 ||
      position - previous > 65_535 ||
      word !== input.readUInt32LE(previous)
    ) {
      position++;
      continue;
    }
    let match = 4;
    while (
      position + match < input.length - 5 &&
      input[position + match] === input[previous + match]
    ) {
      match++;
    }
    sequence(position, match - 4, position - previous);
    position += match;
    anchor = position;
  }
  sequence(input.length);
  return output.subarray(0, cursor);
}

export function encodeLz4Block(input: Uint8Array): Buffer {
  return compressBlock(
    Buffer.from(input.buffer, input.byteOffset, input.byteLength),
    new Int32Array(blockSize),
  );
}

export function encodeHadoopLz4(input: Uint8Array): Buffer {
  if (!input.length) {
    return Buffer.alloc(4);
  }
  const parts: Buffer[] = [];
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const latest = new Int32Array(blockSize);
  for (let offset = 0; offset < bytes.length; offset += blockSize) {
    const block = bytes.subarray(offset, offset + blockSize);
    const chunk = compressBlock(block, latest);
    const header = Buffer.alloc(8);
    // Some Parquet readers require one compressed chunk per Hadoop block.
    header.writeUInt32BE(block.length);
    header.writeUInt32BE(chunk.length, 4);
    parts.push(header, chunk);
  }
  return Buffer.concat(parts);
}

export function decodeHadoopLz4(input: Uint8Array, length: number): Buffer {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const output = Buffer.allocUnsafe(length);
  let offset = 0;
  let position = 0;
  const readSize = (): number => {
    if (offset + 4 > bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Truncated Hadoop LZ4 block header',
      );
    }
    const size = bytes.readUInt32BE(offset);
    offset += 4;
    return size;
  };
  while (offset < bytes.length) {
    const blockSize = readSize();
    const end = position + blockSize;
    if (end > length) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Hadoop LZ4 block size');
    }
    if (blockSize === 0 && (end !== length || offset !== bytes.length)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid empty Hadoop LZ4 block');
    }
    while (position < end) {
      const size = readSize();
      if (!size || offset + size > bytes.length) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Hadoop LZ4 chunk size');
      }
      const next = blockInto(
        bytes.subarray(offset, offset + size),
        output,
        position,
        end,
        position,
      );
      if (next === position) {
        throw new IcebergError('CORRUPT_DATA', 'Empty Hadoop LZ4 chunk');
      }
      position = next;
      offset += size;
    }
  }
  if (position !== length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Hadoop LZ4 block decoded ${position} bytes; expected ${length}`,
    );
  }
  return output;
}

export function encodeLz4Frame(input: Buffer): Buffer {
  const header = Buffer.allocUnsafe(15);
  header.writeUInt32LE(lz4FrameMagic);
  header[4] = 0x68; // Version 1, independent blocks, and content size.
  header[5] = 0x40; // 64 KiB maximum block size.
  header.writeBigUInt64LE(BigInt(input.length), 6);
  header[14] = (xxhash32(header.subarray(4, 14)) >>> 8) & 255;
  const parts: Buffer[] = [header];
  const latest = new Int32Array(blockSize);
  for (let offset = 0; offset < input.length; offset += blockSize) {
    const block = input.subarray(offset, offset + blockSize);
    const compressed = compressBlock(block, latest);
    const raw = compressed.length >= block.length;
    const length = Buffer.allocUnsafe(4);
    length.writeUInt32LE(raw ? block.length + 0x8000_0000 : compressed.length);
    parts.push(length, raw ? block : compressed);
  }
  return Buffer.concat([...parts, Buffer.alloc(4)]);
}
