import { requiredValue } from '../required-value.js';
import { createHash } from 'node:crypto';
import { crc32 } from 'node:zlib';
import { IcebergError } from '../errors.js';
import { checkReadLimit } from '../io/read/limits.js';
import { decodeLzma2 } from './lzma2.js';

const streamMagic = Buffer.of(0xfd, 0x37, 0x7a, 0x58, 0x5a, 0);
const checkSizes = new Map([[0, 0], [1, 4], [4, 8], [10, 32]]);

function invalidXz(reason: string): never {
  throw new IcebergError('CORRUPT_DATA', 'Invalid XZ stream: ' + reason);
}

class XzFields {
  private position = 0;

  constructor(private readonly input: Buffer) {}

  integer(): number {
    let value = 0n;
    for (let shift = 0n; shift < 63n; shift += 7n) {
      const byte = this.input[this.position++];
      if (byte === undefined) {
        return invalidXz('truncated variable-length integer');
      }
      value += BigInt(byte & 127) << shift;
      if (byte < 128) {
        if ((shift && byte === 0) || value > BigInt(Number.MAX_SAFE_INTEGER)) {
          return invalidXz('invalid variable-length integer');
        }
        return Number(value);
      }
    }
    return invalidXz('invalid variable-length integer');
  }

  take(size: number): Buffer {
    const end = this.position + size;
    if (end > this.input.length) {
      return invalidXz('truncated fields');
    }
    const result = this.input.subarray(this.position, end);
    this.position = end;
    return result;
  }

  padding(max = this.input.length): void {
    const rest = this.input.subarray(this.position);
    if (rest.length > max || rest.some((byte) => byte !== 0)) {
      invalidXz('bad padding');
    }
  }
}

interface XzBlock {
  unpadded: number;
  size: number;
}

interface XzStream {
  start: number;
  check: number;
  blocks: XzBlock[];
}

function padded(size: number): number {
  return Math.ceil(size / 4) * 4;
}

function streamAtEnd(
  input: Buffer,
  end: number,
  reserve: (size: number) => void,
): XzStream {
  const footer = end - 12;
  if (
    footer < 20 || input[footer + 10] !== 0x59 || input[footer + 11] !== 0x5a
  ) {
    return invalidXz('bad stream footer');
  }
  const footerCrc = crc32(input.subarray(footer + 4, end - 2));
  if (footerCrc !== input.readUInt32LE(footer)) {
    return invalidXz('bad footer checksum');
  }
  const backward = (input.readUInt32LE(footer + 4) + 1) * 4;
  const indexStart = footer - backward;
  if (indexStart < 12 || backward < 8 || input[indexStart] !== 0) {
    return invalidXz('bad index position');
  }
  const index = input.subarray(indexStart, footer - 4);
  if (crc32(index) !== input.readUInt32LE(footer - 4)) {
    return invalidXz('bad index checksum');
  }
  const fields = new XzFields(index.subarray(1));
  const count = fields.integer();
  if (count > index.length / 2) {
    return invalidXz('bad index record count');
  }
  const blocks: XzBlock[] = [];
  let start = indexStart - 12;
  for (let i = 0; i < count; i++) {
    const unpadded = fields.integer();
    const size = fields.integer();
    if (unpadded < 5 || padded(unpadded) > start) {
      return invalidXz('block exceeds stream size');
    }
    start -= padded(unpadded);
    reserve(size);
    blocks.push({ unpadded, size });
  }
  fields.padding(3);
  const magic = input.subarray(start, start + streamMagic.length);
  const flags = input.subarray(start + 6, start + 8);
  if (!magic.equals(streamMagic) || flags[0] !== 0) {
    return invalidXz('bad stream header');
  }
  const check = requiredValue(flags[1], "streamAtEnd flags element");
  if (!flags.equals(input.subarray(end - 4, end - 2)) ||
    crc32(flags) !== input.readUInt32LE(start + 8)) {
    return invalidXz('stream flags or checksum mismatch');
  }
  return { start, check, blocks };
}

function crc64Tables() {
  const low = new Uint32Array(256);
  const high = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let a = i;
    let b = 0;
    for (let bit = 0; bit < 8; bit++) {
      const odd = a & 1;
      a = (a >>> 1) | (b << 31);
      b >>>= 1;
      if (odd) {
        a ^= 0xd787_0f42;
        b ^= 0xc96c_5795;
      }
    }
    low[i] = a;
    high[i] = b;
  }
  return { low, high };
}
const crc64 = crc64Tables();

function crc64Matches(output: Buffer, expected: Buffer): boolean {
  let low = -1;
  let high = -1;
  for (const byte of output) {
    const i = (low ^ byte) & 255;
    const nextLow = requiredValue(crc64.low[i], "crc64Matches low element");
    const nextHigh = requiredValue(crc64.high[i], "crc64Matches high element");
    low = ((low >>> 8) | (high << 24)) ^ nextLow;
    high = (high >>> 8) ^ nextHigh;
  }
  return ((~low) >>> 0) === expected.readUInt32LE(0) &&
    ((~high) >>> 0) === expected.readUInt32LE(4);
}

function verifyCheck(kind: number, output: Buffer, expected: Buffer): void {
  switch (kind) {
    case 0:
      return;
    case 1:
      if (crc32(output) === expected.readUInt32LE(0)) {
        return;
      }
      break;
    case 4:
      if (crc64Matches(output, expected)) {
        return;
      }
      break;
    case 10:
      if (createHash('sha256').update(output).digest().equals(expected)) {
        return;
      }
  }
  invalidXz('bad block checksum');
}

function undoDelta(output: Buffer, distance: number): void {
  for (let i = distance; i < output.length; i++) {
    output[i] = output.readUInt8(i) + output.readUInt8(i - distance);
  }
}

function decodeFilters(
  fields: XzFields, count: number, data: Buffer, out: Buffer,
): void {
  const filters: ((output: Buffer) => void)[] = [];
  for (let i = 1; i < count; i++) {
    const id = fields.integer();
    const props = fields.take(fields.integer());
    const delta = props[0];
    if (id !== 3 || props.length !== 1 || delta === undefined) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE', `Unsupported XZ filter ${id}`,
      );
    }
    const distance = delta + 1;
    filters.push((output) => undoDelta(output, distance));
  }
  const id = fields.integer();
  const props = fields.take(fields.integer());
  fields.padding();
  const setting = props[0];
  if (
    id !== 0x21 || props.length !== 1 || setting === undefined || setting > 40
  ) {
    invalidXz('bad LZMA2 filter properties');
  }
  const dictionary = setting === 40 ? 0xffff_ffff :
    (2 + (setting & 1)) * 2 ** (Math.floor(setting / 2) + 11);
  decodeLzma2(data, out, dictionary);
  for (const filter of filters.reverse()) {
    filter(out);
  }
}

function decodeBlock(
  bytes: Buffer,
  block: XzBlock,
  check: number,
  out: Buffer,
): void {
  const checkSize = checkSizes.get(check);
  if (checkSize === undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', `Unsupported XZ check ${check}`,
    );
  }
  const signature = bytes[0];
  const flags = requiredValue(bytes[1], "decodeBlock bytes byte");
  if (!signature || (flags & 0x3c) !== 0) {
    invalidXz('bad block header');
  }
  const headerSize = (signature + 1) * 4;
  if (headerSize + checkSize >= block.unpadded) {
    invalidXz('bad block header size');
  }
  const header = bytes.subarray(0, headerSize - 4);
  if (crc32(header) !== bytes.readUInt32LE(headerSize - 4)) {
    invalidXz('bad block header checksum');
  }
  const fields = new XzFields(header.subarray(2));
  const storedSize = block.unpadded - headerSize - checkSize;
  if ((flags & 0x40) && fields.integer() !== storedSize) {
    invalidXz('compressed size does not match the index');
  }
  if ((flags & 0x80) && fields.integer() !== out.length) {
    invalidXz('uncompressed size does not match the index');
  }
  const checkStart = bytes.length - checkSize;
  const dataEnd = headerSize + storedSize;
  if (bytes.subarray(dataEnd, checkStart).some((byte) => byte !== 0)) {
    invalidXz('bad block padding');
  }
  const data = bytes.subarray(headerSize, dataEnd);
  decodeFilters(fields, (flags & 3) + 1, data, out);
  verifyCheck(check, out, bytes.subarray(checkStart));
}

export function decompressXz(input: Buffer, limit: number): Buffer {
  const streams: XzStream[] = [];
  let total = 0;
  const reserve = (size: number) => {
    checkReadLimit(
      BigInt(total) + BigInt(size), limit, 'Avro decoded block size', 'bytes',
      'avroDecodedBlockBytes',
    );
    total += size;
  };
  let end = input.length;
  do {
    while (end >= 4 && input.readUInt32LE(end - 4) === 0) {
      end -= 4;
    }
    const stream = streamAtEnd(input, end, reserve);
    streams.push(stream);
    end = stream.start;
  } while (end);
  const output = Buffer.allocUnsafe(total);
  let position = 0;
  for (const { start, check, blocks } of streams.reverse()) {
    let offset = start + 12;
    for (const block of blocks) {
      const next = offset + padded(block.unpadded);
      const target = output.subarray(position, position + block.size);
      decodeBlock(input.subarray(offset, next), block, check, target);
      position += block.size;
      offset = next;
    }
  }
  return output;
}
