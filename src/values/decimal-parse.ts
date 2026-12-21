/** Reads a decimal already written at its declared scale. */
export function fixedDecimalCoefficient(
  text: string,
  precision: number,
  scale: number,
): bigint | undefined {
  if (scale < 0 || text.length > precision + 3) {
    return;
  }
  const start = text.charCodeAt(0) === 45 ? 1 : 0;
  const point = scale ? text.length - scale - 1 : text.length;
  if (point <= start || (scale && text.charCodeAt(point) !== 46)) {
    return;
  }
  let significant = 0;
  for (let index = start; index < text.length; index++) {
    if (index === point) {
      continue;
    }
    const digit = text.charCodeAt(index);
    if (digit < 48 || digit > 57) {
      return;
    }
    if (significant || digit !== 48) {
      significant++;
    }
  }
  if (significant > precision) {
    return;
  }
  if (!significant) {
    return 0n;
  }
  return BigInt(
    scale ? text.slice(0, point) + text.slice(point + 1) : text,
  );
}
