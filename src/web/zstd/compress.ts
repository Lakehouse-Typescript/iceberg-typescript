import { requiredValue } from '../../required-value.js';
import { maxZstdBlockSize, zstdMagic, ZstdBlockType }
  from '../../compression/zstd-format.js';
import { withIcebergErrorCode } from '../../errors.js';
import { writeZstdSequences } from './sequences.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const minimumMatch = 4;
const frameHeaderSize = 10;
const blockHeaderSize = 3;
const maxLiteralHeaderSize = 3;
const maxGrowableFrame = 16 * bytesPerMebibyte;

function frameBytes(capacity: number): Uint8Array<ArrayBuffer> {
  const start = Math.min(4096, capacity);
  if (
    capacity > maxZstdBlockSize && capacity <= maxGrowableFrame &&
    typeof ArrayBuffer.prototype.resize === 'function' &&
    typeof ArrayBuffer.prototype.transferToFixedLength === 'function'
  ) {
    return new Uint8Array(new ArrayBuffer(start, { maxByteLength: capacity }));
  }
  return new Uint8Array(start);
}

function growFrame(
  output: Uint8Array<ArrayBuffer>, capacity: number, used: number,
): Uint8Array<ArrayBuffer> {
  if (output.buffer.resizable) {
    output.buffer.resize(capacity);
    return output;
  }
  const grown = new Uint8Array(capacity);
  grown.set(output.subarray(0, used));
  return grown;
}

function isRun(block: Uint8Array): boolean {
  const first = block[0];
  if (block.length < 2 || first !== block[block.length - 1]) {
    return false;
  }
  for (let i = 1; i < block.length - 1; i++) {
    if (block[i] !== first) {
      return false;
    }
  }
  return true;
}

function writeLiteralHeader(output: Uint8Array, count: number): number {
  if (count < 32) {
    output[0] = count << 3;
    return 1;
  }
  if (count < 4096) {
    output[0] = (count << 4) | 4;
    output[1] = count >>> 4;
    return 2;
  }
  output[0] = (count << 4) | 12;
  output[1] = count >>> 4;
  output[2] = count >>> 12;
  return 3;
}

function matchEnd(
  block: Uint8Array,
  words: DataView,
  position: number,
  distance: number,
): number {
  let end = position + minimumMatch;
  while (
    end <= block.length - minimumMatch &&
    words.getUint32(end, true) === words.getUint32(end - distance, true)
  ) {
    end += minimumMatch;
  }
  while (end < block.length && block[end] === block[end - distance]) {
    end++;
  }
  return end;
}

class BlockEncoder {
  private readonly heads: Uint32Array;
  private readonly previous: Uint32Array;
  private readonly hashShift: number;
  private readonly sequences: Uint32Array;
  private readonly encoded: Uint8Array;

  constructor(capacity: number, private readonly searchDepth: number) {
    const hashBits = Math.min(16, Math.max(8, 31 - Math.clz32(capacity)));
    this.hashShift = 32 - hashBits;
    this.heads = new Uint32Array(1 << hashBits);
    this.previous = new Uint32Array(searchDepth > 1 ? capacity : 0);
    this.sequences = new Uint32Array(Math.floor(capacity / minimumMatch) * 3);
    // Each sequence uses at most 17 state bits and 49 extra bits.
    this.encoded = new Uint8Array(capacity + this.sequences.length * 3 + 8);
  }

  private remember(word: number, position: number): number {
    const slot = Math.imul(word, 0x9e37_79b1) >>> this.hashShift;
    const prior = requiredValue(this.heads[slot], "remember heads element");
    this.heads[slot] = position + 1;
    if (this.searchDepth > 1) {
      this.previous[position] = prior;
    }
    return prior - 1;
  }

  encode(block: Uint8Array): Uint8Array | undefined {
    const words = new DataView(block.buffer, block.byteOffset, block.length);
    const lastWord = block.length - minimumMatch;
    let literalStart = 0;
    let literalCount = 0;
    let sequenceCount = 0;
    this.heads.fill(0);

    for (let position = 0; position <= lastWord;) {
      const word = words.getUint32(position, true);
      let candidate = this.remember(word, position);
      let bestEnd = position + minimumMatch - 1;
      let distance = 0;
      if (this.searchDepth === 1) {
        if (candidate >= 0 && words.getUint32(candidate, true) === word) {
          distance = position - candidate;
          bestEnd = matchEnd(block, words, position, distance);
        }
      } else {
        for (
          let depth = 0; candidate >= 0 && depth < this.searchDepth; depth++
        ) {
          const gap = position - candidate;
          const current = candidate;
          candidate = requiredValue(
            this.previous[candidate],
            "encode previous element",
          ) - 1;
          if (
            block[bestEnd] !== block[bestEnd - gap] ||
            words.getUint32(current, true) !== word
          ) {
            continue;
          }
          const end = matchEnd(block, words, position, gap);
          if (end > bestEnd) {
            bestEnd = end;
            distance = gap;
          }
          if (end === block.length) {
            break;
          }
        }
      }
      if (distance === 0) {
        position++;
        continue;
      }

      const literalLength = position - literalStart;
      if (literalLength) {
        this.encoded.set(
          block.subarray(literalStart, position),
          maxLiteralHeaderSize + literalCount,
        );
      }
      literalCount += literalLength;
      const index = sequenceCount++ * 3;
      this.sequences[index] = literalLength;
      this.sequences[index + 1] = bestEnd - position;
      this.sequences[index + 2] = distance;
      if (bestEnd - 1 <= lastWord) {
        this.remember(words.getUint32(bestEnd - 1, true), bestEnd - 1);
      }
      position = literalStart = bestEnd;
    }

    if (sequenceCount === 0) {
      return;
    }
    if (literalStart < block.length) {
      this.encoded.set(
        block.subarray(literalStart), maxLiteralHeaderSize + literalCount,
      );
      literalCount += block.length - literalStart;
    }
    const header = writeLiteralHeader(this.encoded, literalCount);
    if (header < maxLiteralHeaderSize && literalCount) {
      this.encoded.copyWithin(
        header, maxLiteralHeaderSize, maxLiteralHeaderSize + literalCount,
      );
    }
    const end = writeZstdSequences(
      this.sequences,
      sequenceCount,
      this.encoded,
      header + literalCount,
    );
    if (end < block.length) {
      return this.encoded.subarray(0, end);
    }
  }
}

function matchSearchDepth(level: number): number {
  if (level >= 10) {
    return 16;
  }
  if (level >= 6) {
    return 8;
  }
  return level >= 3 ? 4 : 1;
}

export function compressZstd(
  input: Uint8Array,
  level = 3,
): Uint8Array<ArrayBuffer> {
  if (!Number.isInteger(level) || level < -131072 || level > 22) {
    throw withIcebergErrorCode(
      new RangeError('Zstandard level must be an integer from -131072 to 22'),
      'INVALID_ARGUMENT',
    );
  }
  if (input.length > 0xffff_ffff) {
    throw withIcebergErrorCode(
      new RangeError('Zstandard input exceeds 32-bit length'),
      'DATA_SIZE_LIMIT',
    );
  }
  // Shared input can change while another worker is reading or writing it.
  const bytes = input.buffer instanceof ArrayBuffer
    ? input
    : new Uint8Array(input);
  const blocks = Math.max(1, Math.ceil(bytes.length / maxZstdBlockSize));
  const capacity = frameHeaderSize + blocks * blockHeaderSize + bytes.length;
  let output = frameBytes(capacity);
  let view = new DataView(output.buffer);
  view.setUint32(0, zstdMagic, true);
  output[4] = 0x80; // Four-byte frame content size with an explicit window.
  output[5] = 0x38; // 128 KiB window.
  view.setUint32(6, bytes.length, true);
  const depth = matchSearchDepth(level);
  let encoder: BlockEncoder | undefined;
  let offset = frameHeaderSize;
  for (let i = 0; i < blocks; i++) {
    const start = i * maxZstdBlockSize;
    const block = bytes.subarray(start, start + maxZstdBlockSize);
    let type = ZstdBlockType.Raw;
    let body = block;
    let length = block.length;
    // Older Zstandard CLIs reject a frame that starts with a run-length block.
    if (level > 0 && i > 0 && isRun(block)) {
      type = ZstdBlockType.RunLength;
      body = block.subarray(0, 1);
    } else if (level > 0 && block.length > minimumMatch) {
      encoder ??= new BlockEncoder(
        Math.min(bytes.length, maxZstdBlockSize), depth,
      );
      const compressed = encoder.encode(block);
      if (compressed) {
        type = ZstdBlockType.Compressed;
        body = compressed;
        length = compressed.length;
      }
    }
    const last = i === blocks - 1;
    const header = (length << 3) | (type << 1) | Number(last);
    const end = offset + blockHeaderSize + body.length;
    if (end > output.length) {
      const grown = growFrame(
        output, Math.min(capacity, Math.max(end, output.length * 2)), offset,
      );
      if (grown !== output) {
        output = grown;
        view = new DataView(output.buffer);
      }
    }
    view.setUint16(offset, header, true);
    output[offset + 2] = header >>> 16;
    offset += blockHeaderSize;
    output.set(body, offset);
    offset += body.length;
  }
  if (offset * 2 < output.length) {
    return output.slice(0, offset);
  }
  const buffer = output.buffer;
  return buffer.resizable
    ? new Uint8Array(buffer.transferToFixedLength(), 0, offset)
    : output.subarray(0, offset);
}
