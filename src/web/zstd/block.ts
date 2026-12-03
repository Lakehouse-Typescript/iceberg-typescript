import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { corruptZstd, ReverseZstdBits, ZstdInput } from './bits.js';
import { fseSymbol, nextFseState, readFseTable } from './entropy.js';
import { ZstdLiterals } from './literals.js';
import {
  literalExtraBits,
  literalLengths,
  literalTable,
  matchExtraBits,
  matchLengths,
  matchTable,
  offsetTable,
} from './tables.js';
import type { FseTable } from './tables.js';

export class ZstdHistory {
  private bytes = new Uint8Array(0);
  private written = 0;
  private blockEnd = 0;

  constructor(
    private readonly limit: number,
    private readonly window: number,
  ) {}

  startBlock(blockLimit: number): void {
    this.blockEnd = this.written + blockLimit;
  }

  private reserve(count: number): number {
    const start = this.written;
    const end = start + count;
    if (end > this.blockEnd) {
      corruptZstd('Zstandard output exceeds the block size');
    }
    if (end > this.limit) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Zstandard output exceeds its size limit',
      );
    }
    if (end > this.bytes.length) {
      const capacity = Math.max(end, 4096, this.bytes.length * 2);
      const grown = new Uint8Array(Math.min(this.limit, capacity));
      grown.set(this.bytes.subarray(0, start));
      this.bytes = grown;
    }
    this.written = end;
    return start;
  }

  append(bytes: Uint8Array, from = 0, end = bytes.length): void {
    const count = end - from;
    if (count === 0) {
      return;
    }
    const start = this.reserve(count);
    const output = this.bytes;
    if (count <= 16) {
      for (let index = 0; index < count; index++) {
        output[start + index] = requiredValue(
          bytes[from + index],
          "append bytes byte",
        );
      }
    } else {
      output.set(
        from === 0 && end === bytes.length ? bytes : bytes.subarray(from, end),
        start,
      );
    }
  }

  run(value: number, count: number): void {
    const start = this.reserve(count);
    this.bytes.fill(value, start, this.written);
  }

  match(distance: number, count: number): void {
    if (distance <= 0 || distance > this.written || distance > this.window) {
      corruptZstd('Invalid Zstandard match distance');
    }
    const start = this.reserve(count);
    const source = start - distance;
    const output = this.bytes;
    if (count <= 16) {
      for (let index = 0; index < count; index++) {
        output[start + index] = requiredValue(
          output[source + index],
          "match output field",
        );
      }
      return;
    }
    let copied = Math.min(distance, count);
    output.copyWithin(start, source, source + copied);
    while (copied < count) {
      const repeat = Math.min(copied, count - copied);
      output.copyWithin(start + copied, start, start + repeat);
      copied += repeat;
    }
  }

  finish(): Uint8Array<ArrayBuffer> {
    return this.bytes.subarray(0, this.written);
  }
}

function sequenceCount(input: ZstdInput): number {
  const first = input.read(1);
  if (first < 128) {
    return first;
  }
  if (first === 255) {
    return input.read(2) + 0x7f00;
  }
  return ((first - 128) << 8) + input.read(1);
}

function sequenceTable(
  input: ZstdInput,
  mode: number,
  defaults: FseTable,
  previous: FseTable | undefined,
  maxSymbol: number,
  maxLog: number,
): FseTable {
  switch (mode) {
    case 0:
      return defaults;
    case 1: {
      const symbol = input.read(1);
      if (symbol > maxSymbol) {
        corruptZstd('Invalid Zstandard run-length sequence symbol');
      }
      return {
        log: 0,
        symbols: Uint8Array.of(symbol),
        baselines: new Uint16Array(1),
        widths: new Uint8Array(1),
      };
    }
    case 2:
      return readFseTable(input, maxSymbol, maxLog);
    default:
      return previous ??
        corruptZstd('Missing previous Zstandard entropy table');
  }
}

const literalCode = { bases: literalLengths, widths: literalExtraBits };
const matchCode = { bases: matchLengths, widths: matchExtraBits };

function readLength(
  code: typeof literalCode,
  symbol: number,
  bits: ReverseZstdBits,
): number {
  const base = code.bases[symbol];
  if (base === undefined) {
    corruptZstd('Invalid Zstandard sequence length symbol');
  }
  return base + bits.read(requiredValue(
    code.widths[symbol],
    "readLength widths element",
  ));
}

export class ZstdBlocks {
  private readonly literals = new ZstdLiterals();
  private literalTable: FseTable | undefined;
  private offsetTable: FseTable | undefined;
  private matchTable: FseTable | undefined;
  private recent = [1, 4, 8];

  read(
    block: Uint8Array,
    blockLimit: number,
    output: ZstdHistory,
  ): void {
    const input = new ZstdInput(block);
    const literals = this.literals.read(input, blockLimit);
    const count = sequenceCount(input);
    if (count === 0) {
      if (input.remaining !== 0) {
        corruptZstd('Unexpected data after Zstandard literals');
      }
      output.append(literals);
      return;
    }
    if (count > Math.floor(blockLimit / 3)) {
      corruptZstd('Too many sequences in Zstandard block');
    }
    const mode = input.read(1);
    if (mode & 3) {
      corruptZstd('Invalid Zstandard sequence mode');
    }
    const literal = sequenceTable(
      input, mode >>> 6, literalTable, this.literalTable, 35, 9,
    );
    const offset = sequenceTable(
      input, (mode >>> 4) & 3, offsetTable, this.offsetTable, 31, 8,
    );
    const match = sequenceTable(
      input, (mode >>> 2) & 3, matchTable, this.matchTable, 52, 9,
    );
    this.literalTable = literal;
    this.offsetTable = offset;
    this.matchTable = match;
    const bits = new ReverseZstdBits(input.rest());
    let literalState = bits.read(literal.log);
    let offsetState = bits.read(offset.log);
    let matchState = bits.read(match.log);
    let cursor = 0;
    for (let i = 0; i < count; i++) {
      const offsetSymbol = fseSymbol(offset, offsetState);
      const offsetValue = ((1 << offsetSymbol) >>> 0) + bits.read(offsetSymbol);
      const matchLength = readLength(
        matchCode, fseSymbol(match, matchState), bits,
      );
      const length = readLength(
        literalCode, fseSymbol(literal, literalState), bits,
      );
      const end = cursor + length;
      if (end > literals.length) {
        corruptZstd('Zstandard sequence exceeds the available literals');
      }
      output.append(literals, cursor, end);
      cursor = end;
      output.match(this.distance(offsetValue, length), matchLength);
      if (i + 1 < count) {
        literalState = nextFseState(literal, literalState, bits);
        matchState = nextFseState(match, matchState, bits);
        offsetState = nextFseState(offset, offsetState, bits);
      }
    }
    bits.finish();
    output.append(literals, cursor);
  }

  private distance(offset: number, literals: number): number {
    const prior = this.recent;
    let index = offset - Number(literals !== 0);
    let distance: number;
    if (offset > 3) {
      index = 3;
      distance = offset - 3;
    } else if (index === 3) {
      distance = requiredValue(prior[0], "distance prior element") - 1;
    } else {
      distance = requiredValue(prior[index], "distance prior element");
    }
    for (let i = Math.min(index, 2); i > 0; i--) {
      prior[i] = requiredValue(prior[i - 1], "distance prior element");
    }
    prior[0] = distance;
    return distance;
  }
}
