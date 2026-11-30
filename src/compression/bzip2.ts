import { IcebergError } from '../errors.js';
import { checkReadLimit } from '../io/read-limits.js';
import { bytesPerKibibyte } from '../units/bytes.js';

const maxBzipOutputChunkBytes = 64 * bytesPerKibibyte;

function invalidBzip2(reason: string): never {
  throw new IcebergError('CORRUPT_DATA', 'Invalid bzip2 stream: ' + reason);
}

function checkedAt<T>(values: ArrayLike<T>, index: number): T {
  return values[index] ?? invalidBzip2('index outside block data');
}

class BzipBits {
  private position = 0;

  constructor(private readonly bytes: Uint8Array) {}

  get more(): boolean {
    return this.position < this.bytes.length * 8;
  }

  read(count: number): number {
    if (this.position + count > this.bytes.length * 8) {
      return invalidBzip2('unexpected end');
    }
    let value = 0;
    while (count > 0) {
      const offset = this.position & 7;
      const width = Math.min(count, 8 - offset);
      const byte = checkedAt(this.bytes, Math.floor(this.position / 8));
      value = value * 2 ** width +
        ((byte >>> (8 - offset - width)) & ((1 << width) - 1));
      this.position += width;
      count -= width;
    }
    return value;
  }

  align(): void {
    if (this.read((8 - (this.position & 7)) & 7) !== 0) {
      invalidBzip2('nonzero stream padding');
    }
  }
}

class BzipHuffman {
  private readonly counts = new Uint16Array(21);
  private readonly starts = new Uint32Array(21);
  private readonly offsets = new Uint16Array(21);
  private readonly symbols: number[];
  private readonly minimum: number;

  constructor(lengths: readonly number[]) {
    this.minimum = Math.min(...lengths);
    for (const length of lengths) {
      this.counts[length] = checkedAt(this.counts, length) + 1;
    }
    this.symbols = Array.from(lengths.entries())
      .sort((a, b) => a[1] - b[1])
      .map(([index]) => index);
    let code = 0;
    let offset = 0;
    for (let length = 1; length <= 20; length++) {
      const count = checkedAt(this.counts, length);
      this.starts[length] = code;
      this.offsets[length] = offset;
      if (code + count > 2 ** length) {
        invalidBzip2('oversubscribed Huffman tree');
      }
      offset += count;
      code = (code + count) * 2;
    }
  }

  read(bits: BzipBits): number {
    let code = bits.read(this.minimum);
    for (let length = this.minimum; length <= 20; length++) {
      const index = code - checkedAt(this.starts, length);
      if (index >= 0 && index < checkedAt(this.counts, length)) {
        const offset = checkedAt(this.offsets, length);
        return checkedAt(this.symbols, offset + index);
      }
      if (length < 20) {
        code = code * 2 + bits.read(1);
      }
    }
    return invalidBzip2('unknown Huffman code');
  }
}

function alphabet(bits: BzipBits): number[] {
  const groups = bits.read(16);
  const symbols: number[] = [];
  for (let group = 0; group < 16; group++) {
    if (groups & (0x8000 >>> group)) {
      const used = bits.read(16);
      for (let bit = 0; bit < 16; bit++) {
        if (used & (0x8000 >>> bit)) {
          symbols.push(group * 16 + bit);
        }
      }
    }
  }
  return symbols;
}

function moveToFront(list: number[], index: number): number {
  const value = checkedAt(list, index);
  for (let i = index; i > 0; i--) {
    list[i] = checkedAt(list, i - 1);
  }
  list[0] = value;
  return value;
}

function blockCodes(bits: BzipBits, size: number): () => number {
  const count = bits.read(3);
  const selectorCount = bits.read(15);
  if (count < 2 || count > 6 || selectorCount === 0 || selectorCount > 18002) {
    return invalidBzip2('bad Huffman table count');
  }
  const tables = Array.from({ length: count }, (_, index) => index);
  const selectors = new Uint8Array(selectorCount);
  for (let i = 0; i < selectorCount; i++) {
    let index = 0;
    while (bits.read(1)) {
      if (++index === count) {
        return invalidBzip2('bad Huffman table selector');
      }
    }
    selectors[i] = moveToFront(tables, index);
  }
  const codes = tables.map(() => {
    let length = bits.read(5);
    const lengths: number[] = [];
    while (lengths.length < size) {
      if (length < 1 || length > 20) {
        return invalidBzip2('bad Huffman code length');
      }
      if (bits.read(1)) {
        length += bits.read(1) ? -1 : 1;
      } else {
        lengths.push(length);
      }
    }
    return new BzipHuffman(lengths);
  });
  let number = 0;
  return () => {
    const selected = selectors[Math.floor(number++ / 50)];
    if (selected === undefined) {
      return invalidBzip2('too few Huffman table selectors');
    }
    return checkedAt(codes, selected).read(bits);
  };
}

function decodeColumn(bits: BzipBits, column: Uint8Array): number {
  const symbols = alphabet(bits);
  if (!symbols.length) {
    return invalidBzip2('empty block alphabet');
  }
  const end = symbols.length + 1;
  const next = blockCodes(bits, end + 1);
  let written = 0;
  let symbol = next();
  while (symbol !== end) {
    if (symbol > 1) {
      if (written === column.length) {
        return invalidBzip2('block exceeds its declared size');
      }
      column[written++] = moveToFront(symbols, symbol - 1);
      symbol = next();
      continue;
    }
    let count = 0;
    let weight = 1;
    do {
      count += (symbol + 1) * weight;
      if (count > column.length - written) {
        return invalidBzip2('block run exceeds its declared size');
      }
      weight *= 2;
      symbol = next();
    } while (symbol < 2);
    column.fill(checkedAt(symbols, 0), written, written + count);
    written += count;
  }
  return written;
}

function bzipCrcTable(): Uint32Array {
  const table = new Uint32Array(256);
  for (let i = 0; i < table.length; i++) {
    let value = i << 24;
    for (let bit = 0; bit < 8; bit++) {
      value = (value << 1) ^ (value < 0 ? 0x04c1_1db7 : 0);
    }
    table[i] = value;
  }
  return table;
}
const crcTable = bzipCrcTable();

class BzipOutput {
  private readonly chunks: Buffer[] = [];
  private length = 0;
  private used = 0;

  constructor(private readonly limit: number) {}

  repeat(value: number, count: number): void {
    checkReadLimit(this.length + count, this.limit, 'Avro decoded block size');
    while (count > 0) {
      let target = this.chunks.at(-1);
      if (!target || this.used === target.length) {
        target = Buffer.allocUnsafe(
          Math.min(maxBzipOutputChunkBytes, this.limit - this.length),
        );
        this.chunks.push(target);
        this.used = 0;
      }
      const take = Math.min(count, target.length - this.used);
      target.fill(value, this.used, this.used + take);
      this.used += take;
      this.length += take;
      count -= take;
    }
  }

  result(): Buffer {
    return Buffer.concat(this.chunks, this.length);
  }
}

function restoreBlock(
  column: Uint8Array,
  count: number,
  original: number,
  links: Uint32Array,
  output: BzipOutput,
): number {
  if (original >= count) {
    return invalidBzip2('bad inverse transform position');
  }
  const slots = new Uint32Array(256);
  for (let i = 0; i < count; i++) {
    const byte = checkedAt(column, i);
    slots[byte] = checkedAt(slots, byte) + 1;
  }
  let offset = 0;
  for (let i = 0; i < slots.length; i++) {
    const frequency = checkedAt(slots, i);
    slots[i] = offset;
    offset += frequency;
  }
  for (let i = 0; i < count; i++) {
    const byte = checkedAt(column, i);
    const slot = checkedAt(slots, byte);
    links[slot] = i;
    slots[byte] = slot + 1;
  }
  let position = checkedAt(links, original);
  let previous = -1;
  let consecutive = 0;
  let crc = -1;
  for (let i = 0; i < count; i++) {
    const value = checkedAt(column, position);
    position = checkedAt(links, position);
    if (consecutive === 4) {
      output.repeat(previous, value);
      for (let j = 0; j < value; j++) {
        crc = (crc << 8) ^ checkedAt(crcTable, (crc >>> 24) ^ previous);
      }
      consecutive = 0;
    } else {
      consecutive = previous === value ? consecutive + 1 : 1;
      previous = value;
      output.repeat(value, 1);
      crc = (crc << 8) ^ checkedAt(crcTable, (crc >>> 24) ^ value);
    }
  }
  if (consecutive === 4) {
    return invalidBzip2('missing run length');
  }
  return (~crc) >>> 0;
}

function decodeStream(bits: BzipBits, output: BzipOutput): void {
  if (bits.read(24) !== 0x42_5a_68) {
    invalidBzip2('bad stream signature');
  }
  const level = bits.read(8) - 0x30;
  if (level < 1 || level > 9) {
    invalidBzip2('bad block size');
  }
  const column = new Uint8Array(level * 100_000);
  const links = new Uint32Array(column.length);
  let combinedCrc = 0;
  for (;;) {
    const marker = bits.read(24) * 2 ** 24 + bits.read(24);
    const expectedCrc = bits.read(32);
    if (marker === 0x1772_4538_5090) {
      if ((combinedCrc >>> 0) !== expectedCrc) {
        invalidBzip2('bad stream checksum');
      }
      bits.align();
      return;
    }
    if (marker !== 0x3141_5926_5359) {
      invalidBzip2('bad block signature');
    }
    if (bits.read(1) !== 0) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE', 'Randomized bzip2 blocks are unsupported',
      );
    }
    const original = bits.read(24);
    const count = decodeColumn(bits, column);
    const checksum = restoreBlock(column, count, original, links, output);
    if (checksum !== expectedCrc) {
      invalidBzip2('bad block checksum');
    }
    combinedCrc = (combinedCrc << 1 | combinedCrc >>> 31) ^ checksum;
  }
}

export function decompressBzip2(input: Uint8Array, limit: number): Buffer {
  const bits = new BzipBits(input);
  const output = new BzipOutput(limit);
  do {
    decodeStream(bits, output);
  } while (bits.more);
  return output.result();
}
