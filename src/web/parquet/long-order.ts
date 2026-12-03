import type { DecodedArray } from '../../parquet/types.js';

export function matchesOrderedLongs(
  values: DecodedArray,
  second: bigint,
  delta: bigint,
): boolean {
  let expected = second;
  for (let row = 2; row < values.length - 1; row++) {
    expected += delta;
    if (values[row] !== expected) {
      return false;
    }
  }
  return true;
}
