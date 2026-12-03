import { requiredValue } from '../../../required-value.js';
import type { DecodedArray } from '../../types.js';

export function matchesOrderedLongs(
  values: DecodedArray,
  second: bigint,
  delta: bigint,
): boolean {
  const slot = BigInt64Array.of(1n);
  const words = new Uint32Array(slot.buffer);
  const lowWord = words[0] ? 0 : 1;
  const highWord = 1 - lowWord;
  slot[0] = delta;
  const lowStep = requiredValue(
    words[lowWord],
    "matchesOrderedLongs words word",
  );
  const highStep = requiredValue(
    words[highWord],
    "matchesOrderedLongs words word",
  );
  slot[0] = second;
  let low = requiredValue(words[lowWord], "matchesOrderedLongs words word");
  let high = requiredValue(words[highWord], "matchesOrderedLongs words word");
  for (let row = 2; row < values.length - 1; row++) {
    const value = values[row];
    if (typeof value !== 'bigint') {
      return false;
    }
    const sum = low + lowStep;
    low = sum >>> 0;
    high = (high + highStep + Number(sum > 0xffff_ffff)) >>> 0;
    slot[0] = value;
    if (words[lowWord] !== low || words[highWord] !== high) {
      return false;
    }
  }
  return true;
}
