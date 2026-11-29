import {
  literalExtraBits,
  literalLengths,
  literalTable,
  matchExtraBits,
  matchLengths,
  matchTable,
  offsetTable,
} from './zstd-tables.js';
import type { FseTable } from './zstd-tables.js';

function encodingTable(table: FseTable, alphabetSize: number) {
  const size = table.symbols.length;
  const initial = new Uint8Array(alphabetSize);
  const previous = new Uint8Array(alphabetSize * size);
  // Invert the decoder's transitions so we can encode from last to first.
  for (const [state, symbol] of table.symbols.entries()) {
    const start = symbol * size + (table.baselines[state] ?? 0);
    const width = table.widths[state] ?? 0;
    previous.fill(state, start, start + (1 << width));
    initial[symbol] = state;
  }
  return { ...table, size, initial, previous };
}

const literalEncoder = encodingTable(literalTable, literalLengths.length);
const matchEncoder = encodingTable(matchTable, matchLengths.length);
const offsetEncoder = encodingTable(offsetTable, 29);

class SequenceBits {
  private offset: number;
  private value = 0;
  private count = 0;

  constructor(private readonly output: Uint8Array, start: number) {
    this.offset = start;
  }

  write(value: number, width: number): void {
    this.value |= value << this.count;
    this.count += width;
    while (this.count >= 8) {
      this.output[this.offset++] = this.value;
      this.value >>>= 8;
      this.count -= 8;
    }
  }

  finish(): number {
    this.write(1, 1);
    if (this.count !== 0) {
      this.output[this.offset++] = this.value;
    }
    return this.offset;
  }
}

type EncodingTable = ReturnType<typeof encodingTable>;

function writeTransition(
  bits: SequenceBits,
  table: EncodingTable,
  symbol: number,
  next: number,
): number {
  const state = table.previous[symbol * table.size + next] ?? 0;
  bits.write(next - (table.baselines[state] ?? 0), table.widths[state] ?? 0);
  return state;
}

function lengthCode(value: number, bases: readonly number[], low: number) {
  let high = bases.length;
  while (high - low > 1) {
    const middle = (high + low) >>> 1;
    if (value < (bases[middle] ?? 0)) {
      high = middle;
    } else {
      low = middle;
    }
  }
  return low;
}

export function writeZstdSequences(
  sequences: Uint32Array,
  count: number,
  output: Uint8Array,
  start: number,
): number {
  let offset = start;
  if (count < 128) {
    output[offset++] = count;
  } else if (count < 0x7f00) {
    output[offset++] = 128 + (count >>> 8);
    output[offset++] = count;
  } else {
    output[offset++] = 255;
    output[offset++] = count - 0x7f00;
    output[offset++] = (count - 0x7f00) >>> 8;
  }
  output[offset++] = 0; // Predefined tables for all three sequence symbols.
  const bits = new SequenceBits(output, offset);
  let literalState = 0;
  let matchState = 0;
  let offsetState = 0;

  for (let i = count - 1; i >= 0; i--) {
    const literal = sequences[i * 3] ?? 0;
    const match = sequences[i * 3 + 1] ?? 0;
    // Offset values 1 through 3 are reserved for repeat offsets.
    const distance = (sequences[i * 3 + 2] ?? 0) + 3;
    const ll = literal < 16 ? literal : lengthCode(literal, literalLengths, 16);
    const ml = match < 35 ? match - 3 : lengthCode(match, matchLengths, 32);
    const of = 31 - Math.clz32(distance);

    // The decoder reads each sequence and its transitions in reverse order.
    if (i === count - 1) {
      literalState = literalEncoder.initial[ll] ?? 0;
      matchState = matchEncoder.initial[ml] ?? 0;
      offsetState = offsetEncoder.initial[of] ?? 0;
    } else {
      offsetState = writeTransition(bits, offsetEncoder, of, offsetState);
      matchState = writeTransition(bits, matchEncoder, ml, matchState);
      literalState = writeTransition(bits, literalEncoder, ll, literalState);
    }
    bits.write(literal - (literalLengths[ll] ?? 0), literalExtraBits[ll] ?? 0);
    bits.write(match - (matchLengths[ml] ?? 0), matchExtraBits[ml] ?? 0);
    bits.write(distance - (1 << of), of);
  }

  bits.write(matchState, matchEncoder.log);
  bits.write(offsetState, offsetEncoder.log);
  bits.write(literalState, literalEncoder.log);
  return bits.finish();
}
