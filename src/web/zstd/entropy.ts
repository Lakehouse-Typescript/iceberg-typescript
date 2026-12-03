import { requiredValue } from '../../required-value.js';
import { corruptZstd, ForwardZstdBits } from './bits.js';
import type { ReverseZstdBits, ZstdInput } from './bits.js';
import { buildFseTable } from './tables.js';
import type { FseTable } from './tables.js';

// RFC 8878 section 4.1.1. The table ends at the normalized probability sum.
export function readFseTable(
  input: ZstdInput,
  maxSymbol: number,
  maxLog: number,
): FseTable {
  const bits = new ForwardZstdBits(input.rest());
  const log = bits.read(4) + 5;
  if (log > maxLog) {
    corruptZstd('Invalid Zstandard entropy table accuracy');
  }
  const distribution = new Int16Array(maxSymbol + 1);
  let threshold = 1 << log;
  let remaining = threshold + 1;
  let width = log + 1;
  let symbol = 0;
  let present = 0;
  while (remaining > 1 && symbol <= maxSymbol) {
    const shorter = 2 * threshold - 1 - remaining;
    const low = bits.peek(width - 1);
    let value: number;
    if (low < shorter) {
      value = bits.read(width - 1);
    } else {
      value = bits.read(width);
      if (value >= threshold) {
        value -= shorter;
      }
    }
    const count = value - 1;
    distribution[symbol++] = count;
    if (count === 0) {
      let skip: number;
      do {
        skip = bits.read(2);
        symbol += skip;
        if (symbol > maxSymbol) {
          corruptZstd('Invalid Zstandard entropy alphabet');
        }
      } while (skip === 3);
    } else {
      present++;
      remaining -= Math.abs(count);
    }
    if (remaining < 1) {
      corruptZstd('Invalid Zstandard entropy probabilities');
    }
    while (remaining < threshold) {
      threshold >>>= 1;
      width--;
    }
  }
  if (remaining !== 1 || present < 2) {
    corruptZstd('Invalid Zstandard entropy probabilities');
  }
  input.take(bits.bytesRead);
  return buildFseTable(distribution, log);
}

export function fseSymbol(table: FseTable, state: number): number {
  return requiredValue(table.symbols[state], "fseSymbol symbols element");
}

export function nextFseState(
  table: FseTable,
  state: number,
  bits: ReverseZstdBits,
): number {
  return requiredValue(
    table.baselines[state],
    "nextFseState baselines element",
  ) + bits.read(requiredValue(
    table.widths[state],
    "nextFseState widths element",
  ));
}
