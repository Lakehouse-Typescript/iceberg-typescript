import type { IntegerRange } from '../predicate/expression/types.js';
import { requiredValue } from '../required-value.js';

export function intBound(bytes: Uint8Array): number {
  return (
    requiredValue(bytes[0], 'integer bound byte 0') |
    (requiredValue(bytes[1], 'integer bound byte 1') << 8) |
    (requiredValue(bytes[2], 'integer bound byte 2') << 16) |
    (requiredValue(bytes[3], 'integer bound byte 3') << 24)
  );
}

/** A contradictory pair supplies no evidence for skipping a file. */
export function integerBoundsExclude(
  minimum: number | undefined,
  maximum: number | undefined,
  { lower, upper }: Pick<IntegerRange, 'lower' | 'upper'>,
): boolean {
  if (minimum !== undefined && maximum !== undefined && minimum > maximum) {
    return false;
  }
  return (minimum !== undefined && minimum >= upper) ||
    (maximum !== undefined && maximum < lower);
}
