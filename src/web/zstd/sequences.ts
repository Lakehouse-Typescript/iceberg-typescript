import { requiredValue } from '../../required-value.js';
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

function encodingTable(table: FseTable, alphabetSize: number) {
  const size = table.symbols.length;
  const initial = new Uint8Array(alphabetSize);
  const previous = new Uint8Array(alphabetSize * size);
  // Invert the decoder's transitions so we can encode from last to first.
  for (const [state, symbol] of table.symbols.entries()) {
    const start = symbol * size + requiredValue(
      table.baselines[state],
      "encodingTable baselines element",
    );
    const width = requiredValue(
      table.widths[state],
      "encodingTable widths element",
    );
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
  const state = requiredValue(
    table.previous[symbol * table.size + next],
    "writeTransition previous element",
  );
  bits.write(next - requiredValue(
    table.baselines[state],
    "writeTransition baselines element",
  ), requiredValue(
    table.widths[state],
    "writeTransition widths element",
  ));
  return state;
}

function lengthCode(value: number, bases: readonly number[], low: number) {
  let high = bases.length;
  while (high - low > 1) {
    const middle = (high + low) >>> 1;
    if (value < requiredValue(bases[middle], "lengthCode bases element")) {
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
    const literal = requiredValue(
      sequences[i * 3],
      "writeZstdSequences sequences element",
    );
    const match = requiredValue(
      sequences[i * 3 + 1],
      "writeZstdSequences sequences element",
    );
    // Offset values 1 through 3 are reserved for repeat offsets.
    const distance = requiredValue(
      sequences[i * 3 + 2],
      "writeZstdSequences sequences element",
    ) + 3;
    const literalLengthCode = literal < 16
      ? literal
      : lengthCode(literal, literalLengths, 16);
    const matchLengthCode = match < 35
      ? match - 3
      : lengthCode(match, matchLengths, 32);
    const offsetCode = 31 - Math.clz32(distance);

    // The decoder reads each sequence and its transitions in reverse order.
    if (i === count - 1) {
      literalState = requiredValue(
        literalEncoder.initial[literalLengthCode],
        "writeZstdSequences initial element",
      );
      matchState = requiredValue(
        matchEncoder.initial[matchLengthCode],
        "writeZstdSequences initial element",
      );
      offsetState = requiredValue(
        offsetEncoder.initial[offsetCode],
        "writeZstdSequences initial element",
      );
    } else {
      offsetState = writeTransition(
        bits, offsetEncoder, offsetCode, offsetState,
      );
      matchState = writeTransition(
        bits, matchEncoder, matchLengthCode, matchState,
      );
      literalState = writeTransition(
        bits, literalEncoder, literalLengthCode, literalState,
      );
    }
    bits.write(
      literal - requiredValue(
        literalLengths[literalLengthCode],
        "writeZstdSequences literalLengths value",
      ),
      requiredValue(
        literalExtraBits[literalLengthCode],
        "writeZstdSequences literalExtraBits element",
      ),
    );
    bits.write(
      match - requiredValue(
        matchLengths[matchLengthCode],
        "writeZstdSequences matchLengths value",
      ),
      requiredValue(
        matchExtraBits[matchLengthCode],
        "writeZstdSequences matchExtraBits element",
      ),
    );
    bits.write(distance - (1 << offsetCode), offsetCode);
  }

  bits.write(matchState, matchEncoder.log);
  bits.write(offsetState, offsetEncoder.log);
  bits.write(literalState, literalEncoder.log);
  return bits.finish();
}
