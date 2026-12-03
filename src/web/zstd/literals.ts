import { requiredValue } from '../../required-value.js';
import { corruptZstd, reverseZstdStart, ReverseZstdBits, ZstdInput }
  from './bits.js';
import { fseSymbol, nextFseState, readFseTable } from './entropy.js';

function huffmanWeights(input: ZstdInput): number[] {
  const header = input.read(1);
  if (header >= 128) {
    const count = header - 127;
    const nibbles = input.take(Math.ceil(count / 2));
    return Array.from({ length: count }, (_, i) => {
      const byte = requiredValue(
        nibbles[i >>> 1],
        "huffmanWeights nibbles element",
      );
      return (i & 1) === 0 ? byte >>> 4 : byte & 15;
    });
  }

  const packed = new ZstdInput(input.take(header));
  const table = readFseTable(packed, 11, 6);
  const bits = new ReverseZstdBits(packed.rest());
  const weights: number[] = [];
  // The two states alternate. The overflow state and its partner each
  // contribute their final symbol without consuming any more bits.
  let current = bits.read(table.log);
  let other = bits.read(table.log);
  while (weights.length < 254) {
    weights.push(fseSymbol(table, current));
    if (requiredValue(
      table.widths[current],
      "huffmanWeights widths element",
    ) > bits.remaining) {
      weights.push(fseSymbol(table, other));
      return weights;
    }
    const next = nextFseState(table, current, bits);
    current = other;
    other = next;
  }
  return corruptZstd('Too many Zstandard Huffman weights');
}

function readHuffmanTable(input: ZstdInput) {
  const weights = huffmanWeights(input);
  const counts = new Uint16Array(12);
  let sum = 0;
  for (const weight of weights) {
    if (weight > 11) {
      corruptZstd('Invalid Zstandard Huffman weight');
    }
    if (weight !== 0) {
      sum += 1 << (weight - 1);
      counts[weight] = requiredValue(
        counts[weight],
        "readHuffmanTable counts element",
      ) + 1;
    }
  }
  const width = 32 - Math.clz32(sum);
  const size = 1 << width;
  const missing = size - sum;
  if (sum === 0 || width > 11 || (missing & (missing - 1)) !== 0) {
    corruptZstd('Invalid Zstandard Huffman tree');
  }
  const implicit = 32 - Math.clz32(missing);
  counts[implicit] = requiredValue(
    counts[implicit],
    "readHuffmanTable counts element",
  ) + 1;
  weights.push(implicit);
  const shortestRank = requiredValue(
    counts[1],
    "readHuffmanTable counts element",
  );
  if (shortestRank < 2) {
    corruptZstd('Invalid Zstandard Huffman tree');
  }

  const starts = new Uint16Array(width + 1);
  for (let weight = 1; weight < width; weight++) {
    starts[weight + 1] =
      requiredValue(
        starts[weight],
        "readHuffmanTable starts element",
      ) + (requiredValue(
        counts[weight],
        "readHuffmanTable counts element",
      ) << (weight - 1));
  }
  const entries = new Uint16Array(size);
  for (const [symbol, weight] of weights.entries()) {
    if (weight === 0) {
      continue;
    }
    const start = requiredValue(
      starts[weight],
      "readHuffmanTable starts element",
    );
    const end = start + (1 << (weight - 1));
    entries.fill((symbol << 4) | (width + 1 - weight), start, end);
    starts[weight] = end;
  }
  return { width, entries };
}

type HuffmanTable = ReturnType<typeof readHuffmanTable>;
const sizeWidths = [10, 10, 14, 18];

function readHuffmanStream(
  encoded: Uint8Array,
  target: Uint8Array,
  start: number,
  size: number,
  table: HuffmanTable,
): void {
  const { width, entries } = table;
  const mask = (1 << width) - 1;
  const lastWord = encoded.length - 4;
  let position = reverseZstdStart(encoded);
  const view = new DataView(
    encoded.buffer, encoded.byteOffset, encoded.byteLength,
  );
  const end = start + size;
  for (let index = start; index < end; index++) {
    const missing = Math.max(0, width - position);
    const next = position - width + missing;
    const byte = next >>> 3;
    const first = requiredValue(
      encoded[byte],
      "readHuffmanStream encoded element",
    );
    const word = byte <= lastWord
      ? view.getUint32(byte, true)
      : first |
        ((encoded[byte + 1] ?? 0) << 8) | ((encoded[byte + 2] ?? 0) << 16);
    const entry = requiredValue(
      entries[((word >>> (next & 7)) << missing) & mask],
      "readHuffmanStream entries element",
    );
    const used = entry & 15;
    position -= used;
    if (position < 0) {
      corruptZstd('Truncated Zstandard bitstream');
    }
    target[index] = entry >>> 4;
  }
  if (position !== 0) {
    corruptZstd('Unconsumed bits in Zstandard bitstream');
  }
}

function readHuffmanStreams(
  input: ZstdInput,
  size: number,
  streams: number,
  table: HuffmanTable,
): Uint8Array {
  const output = new Uint8Array(size);
  if (streams === 1) {
    readHuffmanStream(input.rest(), output, 0, size, table);
    return output;
  }

  const sizes = [input.read(2), input.read(2), input.read(2)];
  const quarter = Math.ceil(size / 4);
  const last = size - 3 * quarter;
  if (last < 0) {
    corruptZstd('Invalid Zstandard Huffman stream sizes');
  }
  for (const [index, encodedSize] of sizes.entries()) {
    const start = index * quarter;
    readHuffmanStream(input.take(encodedSize), output, start, quarter, table);
  }
  readHuffmanStream(input.rest(), output, 3 * quarter, last, table);
  return output;
}

export class ZstdLiterals {
  private table: HuffmanTable | undefined;

  read(input: ZstdInput, blockLimit: number): Uint8Array {
    const header = input.peekByte();
    const type = header & 3;
    const format = (header >>> 2) & 3;
    if (type < 2) {
      const size = this.plainSize(input, format);
      this.checkSize(size, blockLimit);
      if (type === 0) {
        return input.take(size);
      }
      return new Uint8Array(size).fill(input.read(1));
    }

    const width = requiredValue(sizeWidths[format], "read sizeWidths element");
    const descriptor = input.read((2 * width + 4) / 8);
    const size = Math.floor(descriptor / 16) & ((1 << width) - 1);
    this.checkSize(size, blockLimit);
    const encoded = new ZstdInput(input.take(
      Math.floor(descriptor / 2 ** (width + 4)),
    ));
    if (type === 2) {
      this.table = readHuffmanTable(encoded);
    }
    const table = this.table ??
      corruptZstd('Missing previous Zstandard Huffman tree');
    return readHuffmanStreams(encoded, size, format === 0 ? 1 : 4, table);
  }

  private plainSize(input: ZstdInput, format: number): number {
    if ((format & 1) === 0) {
      return input.read(1) >>> 3;
    }
    return input.read(format === 1 ? 2 : 3) >>> 4;
  }

  private checkSize(size: number, limit: number): void {
    if (size > limit) {
      corruptZstd('Zstandard literals exceed the block size');
    }
  }
}
