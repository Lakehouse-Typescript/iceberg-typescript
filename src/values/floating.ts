export function floatFromInteger(value: bigint): number {
  const magnitude = value < 0n ? -value : value;
  if (magnitude >= 1n << 128n) {
    return value < 0n ? -Infinity : Infinity;
  }
  const shift = BigInt(magnitude.toString(2).length - 24);
  if (shift <= 0n) {
    return Number(value);
  }
  // Round directly to the float significand to avoid rounding through a double
  // first.
  const significand = magnitude >> shift;
  const remainder = magnitude - (significand << shift);
  const halfway = 1n << (shift - 1n);
  const roundUp =
    remainder > halfway || (remainder === halfway && (significand & 1n) === 1n);
  const rounded = (significand + BigInt(roundUp)) << shift;
  return Math.fround(Number(value < 0n ? -rounded : rounded));
}

export function floatingFromInteger(
  type: 'float' | 'double',
  value: bigint,
): number {
  return type === 'float' ? floatFromInteger(value) : Number(value);
}
