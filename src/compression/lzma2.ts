import { IcebergError } from '../errors.js';

const initialLzmaProbability = 1_024;
const lzma2LargeChunkSizeUnit = 1 << 16;

function invalidLzma2(reason: string): never {
  throw new IcebergError('CORRUPT_DATA', 'Invalid LZMA2 chunk: ' + reason);
}

class RangeDecoder {
  private range = 0xffff_ffff;
  private code: number;
  private offset = 5;

  constructor(private readonly input: Buffer) {
    if (input.length < 5 || input[0] !== 0) {
      invalidLzma2('bad range decoder header');
    }
    this.code = input.readUInt32BE(1);
  }

  private normalize(): void {
    if (this.range < 0x0100_0000) {
      const byte = this.input[this.offset++];
      if (byte === undefined) {
        invalidLzma2('truncated range data');
      }
      this.range = (this.range * 256) >>> 0;
      this.code = (this.code * 256 + byte) >>> 0;
    }
  }

  bit(probs: Uint16Array, index: number): number {
    this.normalize();
    const prob = probs[index];
    if (prob === undefined) {
      invalidLzma2('invalid probability index');
    }
    const bound = (this.range >>> 11) * prob;
    if (this.code < bound) {
      this.range = bound;
      probs[index] = prob + ((2048 - prob) >>> 5);
      return 0;
    }
    this.range -= bound;
    this.code -= bound;
    probs[index] = prob - (prob >>> 5);
    return 1;
  }

  tree(probs: Uint16Array, bits: number, offset = 0): number {
    let symbol = 1;
    for (let i = 0; i < bits; i++) {
      symbol = symbol * 2 + this.bit(probs, offset + symbol);
    }
    return symbol - 2 ** bits;
  }

  reverse(probs: Uint16Array, bits: number, offset = 0): number {
    let symbol = 1;
    let result = 0;
    for (let i = 0; i < bits; i++) {
      const bit = this.bit(probs, offset + symbol);
      symbol = symbol * 2 + bit;
      result += bit * 2 ** i;
    }
    return result;
  }

  direct(bits: number): number {
    let result = 0;
    for (let i = 0; i < bits; i++) {
      this.normalize();
      this.range >>>= 1;
      const bit = Number(this.code >= this.range);
      this.code -= bit * this.range;
      result = result * 2 + bit;
    }
    return result;
  }

  finish(): void {
    this.normalize();
    if (this.code !== 0 || this.offset !== this.input.length) {
      invalidLzma2('unexpected range data at chunk end');
    }
  }
}

function probabilities(length: number): Uint16Array {
  return new Uint16Array(length).fill(initialLzmaProbability);
}

class LengthDecoder {
  private readonly choices = probabilities(2);
  private readonly low = probabilities(16 * 8);
  private readonly mid = probabilities(16 * 8);
  private readonly high = probabilities(256);

  read(range: RangeDecoder, posState: number): number {
    if (!range.bit(this.choices, 0)) {
      return 2 + range.tree(this.low, 3, posState * 8);
    }
    if (!range.bit(this.choices, 1)) {
      return 10 + range.tree(this.mid, 3, posState * 8);
    }
    return 18 + range.tree(this.high, 8);
  }
}

class LzmaState {
  private readonly posMask: number;
  private readonly literalPosMask: number;
  private readonly literalContext: number;
  private readonly literals: Uint16Array;
  private readonly match = probabilities(12 * 16);
  private readonly rep = probabilities(12);
  private readonly repGroup0 = probabilities(12);
  private readonly repGroup1 = probabilities(12);
  private readonly repGroup2 = probabilities(12);
  private readonly longRep0 = probabilities(12 * 16);
  private readonly matchLength = new LengthDecoder();
  private readonly repLength = new LengthDecoder();
  private readonly slots = probabilities(4 * 64);
  private readonly specialDistances = probabilities(114);
  private readonly alignment = probabilities(16);
  private readonly recent: [number, number, number, number] = [0, 0, 0, 0];
  private state = 0;

  constructor(properties: number) {
    const posBits = Math.floor(properties / 45);
    const literalPosBits = Math.floor((properties % 45) / 9);
    const literalContext = properties % 9;
    if (posBits > 4 || literalPosBits + literalContext > 4) {
      invalidLzma2('invalid model properties');
    }
    this.posMask = (1 << posBits) - 1;
    this.literalPosMask = (1 << literalPosBits) - 1;
    this.literalContext = literalContext;
    this.literals = probabilities(0x300 << (literalPosBits + literalContext));
  }

  private literal(
    range: RangeDecoder, pos: number, last: number, match: number,
  ) {
    const context = ((pos & this.literalPosMask) << this.literalContext) +
      (last >>> (8 - this.literalContext));
    const offset = context * 0x300;
    let symbol = 1;
    if (this.state >= 7) {
      for (let i = 7; i >= 0; i--) {
        const matchBit = (match >>> i) & 1;
        const bit = range.bit(
          this.literals, offset + (matchBit + 1) * 256 + symbol,
        );
        symbol = symbol * 2 + bit;
        if (matchBit !== bit) {
          break;
        }
      }
    }
    while (symbol < 256) {
      symbol = symbol * 2 + range.bit(this.literals, offset + symbol);
    }
    this.state = this.state < 4 ? 0 : this.state - (this.state < 10 ? 3 : 6);
    return symbol - 256;
  }

  private distance(range: RangeDecoder, length: number): number {
    const slot = range.tree(this.slots, 6, Math.min(3, length - 2) * 64);
    if (slot < 4) {
      return slot;
    }
    const bits = (slot >>> 1) - 1;
    const prefix = (2 + (slot & 1)) * 2 ** bits;
    if (slot < 14) {
      return prefix + range.reverse(
        this.specialDistances, bits, prefix - slot - 1,
      );
    }
    return prefix + range.direct(bits - 4) * 16 +
      range.reverse(this.alignment, 4);
  }

  private matchSize(
    range: RangeDecoder, pos: number, matchState: number,
  ): number {
    const state = this.state;
    if (!range.bit(this.rep, state)) {
      const length = this.matchLength.read(range, pos);
      const [first, second, third] = this.recent;
      this.recent[0] = this.distance(range, length);
      this.recent[1] = first;
      this.recent[2] = second;
      this.recent[3] = third;
      this.state = state < 7 ? 7 : 10;
      return length;
    }
    if (!range.bit(this.repGroup0, state)) {
      if (!range.bit(this.longRep0, matchState)) {
        this.state = state < 7 ? 9 : 11;
        return 1;
      }
    } else {
      const index = !range.bit(this.repGroup1, state)
        ? 1 : 2 + range.bit(this.repGroup2, state);
      const [first, second, third, fourth] = this.recent;
      if (index === 3) {
        this.recent[3] = third;
        this.recent[2] = second;
        this.recent[0] = fourth;
      } else if (index === 2) {
        this.recent[2] = second;
        this.recent[0] = third;
      } else {
        this.recent[0] = second;
      }
      this.recent[1] = first;
    }
    this.state = state < 7 ? 8 : 11;
    return this.repLength.read(range, pos);
  }

  decode(
    input: Buffer,
    output: Buffer,
    start: number,
    end: number,
    dictionaryStart: number,
    dictionarySize: number,
  ): void {
    const range = new RangeDecoder(input);
    let offset = start;
    while (offset < end) {
      const pos = offset - dictionaryStart;
      const posState = pos & this.posMask;
      const matchState = this.state * 16 + posState;
      if (!range.bit(this.match, matchState)) {
        const last = pos ? output.readUInt8(offset - 1) : 0;
        const match = this.state >= 7
          ? this.history(output, offset, pos, dictionarySize) : 0;
        output[offset++] = this.literal(range, pos, last, match);
        continue;
      }
      const length = this.matchSize(range, posState, matchState);
      if (length > end - offset) {
        invalidLzma2('match exceeds output size');
      }
      const distance = this.recent[0] + 1;
      this.checkDistance(distance, pos, dictionarySize);
      for (let i = 0; i < length; i++) {
        output[offset] = output.readUInt8(offset - distance);
        offset++;
      }
    }
    range.finish();
  }

  private history(out: Buffer, offset: number, pos: number, size: number) {
    const distance = this.recent[0] + 1;
    this.checkDistance(distance, pos, size);
    return out.readUInt8(offset - distance);
  }

  private checkDistance(distance: number, pos: number, size: number): void {
    if (distance > pos || distance > size) {
      invalidLzma2('invalid dictionary distance');
    }
  }
}

export function decodeLzma2(
  bytes: Buffer, output: Buffer, dictionary: number,
): void {
  let offset = 0;
  let position = 0;
  let dictionaryStart: number | undefined;
  let properties: number | undefined;
  let model: LzmaState | undefined;
  while (offset < bytes.length) {
    const control = bytes.readUInt8(offset++);
    if (control === 0) {
      if (offset !== bytes.length || position !== output.length) {
        invalidLzma2('wrong block size');
      }
      return;
    }
    if (control === 1 || control >= 0xe0) {
      dictionaryStart = position;
      properties = undefined;
      model = undefined;
    }
    if (dictionaryStart === undefined || offset + 2 > bytes.length) {
      invalidLzma2('missing dictionary reset or chunk size');
    }
    const compressed = control >= 0x80;
    if (!compressed && control > 2) {
      invalidLzma2('invalid control byte');
    }
    const largeSize = compressed
      ? (control & 31) * lzma2LargeChunkSizeUnit
      : 0;
    const outputSize = largeSize + bytes.readUInt16BE(offset) + 1;
    offset += 2;
    if (outputSize > output.length - position) {
      invalidLzma2('chunk exceeds block output size');
    }
    if (compressed) {
      if (offset + 2 > bytes.length) {
        invalidLzma2('missing compressed size');
      }
      const inputSize = bytes.readUInt16BE(offset) + 1;
      offset += 2;
      if (control >= 0xc0) {
        properties = bytes[offset++];
      }
      if (properties === undefined || offset + inputSize > bytes.length) {
        invalidLzma2('missing model properties or chunk data');
      }
      if (control >= 0xa0) {
        model = new LzmaState(properties);
      }
      if (!model) {
        invalidLzma2('missing model reset');
      }
      model.decode(
        bytes.subarray(offset, offset + inputSize),
        output, position, position + outputSize, dictionaryStart, dictionary,
      );
      offset += inputSize;
    } else {
      if (offset + outputSize > bytes.length) {
        invalidLzma2('truncated uncompressed chunk');
      }
      bytes.copy(output, position, offset, offset + outputSize);
      offset += outputSize;
    }
    position += outputSize;
  }
  invalidLzma2('missing end marker');
}
