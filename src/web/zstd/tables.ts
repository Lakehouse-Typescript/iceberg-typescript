// RFC 8878, sections 3.1.1.3.2.1 and 3.1.1.3.2.2.
import { requiredValue } from '../../required-value.js';

export const literalLengths = [
  0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
  16, 18, 20, 22, 24, 28, 32, 40, 48, 64, 128, 256, 512, 1024,
  2048, 4096, 8192, 16384, 32768, 65536,
];
export const literalExtraBits = [
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
];
export const matchLengths = [
  3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
  19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34,
  35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027,
  2051, 4099, 8195, 16387, 32771, 65539,
];
export const matchExtraBits = [
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
  1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
];

export function buildFseTable(
  distribution: readonly number[] | Int16Array,
  log: number,
) {
  const size = 1 << log;
  const symbols = new Uint8Array(size);
  const next = new Uint16Array(distribution.length);
  let high = size - 1;
  for (const [symbol, count] of distribution.entries()) {
    if (count === -1) {
      symbols[high--] = symbol;
    }
    next[symbol] = Math.abs(count);
  }
  const step = (size >> 1) + (size >> 3) + 3;
  let position = 0;
  for (const [symbol, count] of distribution.entries()) {
    for (let i = 0; i < count; i++) {
      symbols[position] = symbol;
      do {
        position = (position + step) & (size - 1);
      } while (position > high);
    }
  }

  const baselines = new Uint16Array(size);
  const widths = new Uint8Array(size);
  for (const [state, symbol] of symbols.entries()) {
    const ordinal = requiredValue(next[symbol], 'FSE next-state ordinal');
    next[symbol] = ordinal + 1;
    const width = log - (31 - Math.clz32(ordinal));
    baselines[state] = (ordinal << width) - size;
    widths[state] = width;
  }
  return { log, symbols, baselines, widths };
}

export type FseTable = ReturnType<typeof buildFseTable>;

export const literalTable = buildFseTable([
  4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1,
  2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1, -1, -1, -1, -1,
], 6);
export const matchTable = buildFseTable([
  1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
  1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
  1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1,
  -1, -1, -1, -1, -1,
], 6);
export const offsetTable = buildFseTable([
  1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
  1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1,
], 5);
