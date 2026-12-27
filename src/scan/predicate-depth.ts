import { IcebergError } from '../errors.js';

export const maximumScanPredicateDepth = 256;

function childValues(value: object): unknown[] {
  if (ArrayBuffer.isView(value)) {
    return [];
  }
  if (Array.isArray(value)) {
    const values: unknown[] = value;
    return values;
  }
  const values: unknown[] = [];
  for (const key of Object.keys(value)) {
    const child: unknown = Reflect.get(value, key);
    values.push(child);
  }
  return values;
}

export function assertScanPredicateDepth(value: unknown): void {
  const pending: Array<{ value: unknown; depth: number }> = [
    { value, depth: 0 },
  ];
  const visitedDepth = new WeakMap<object, number>();
  while (pending.length > 0) {
    const current = pending.pop();
    if (!current || current.value === null ||
      typeof current.value !== 'object') {
      continue;
    }
    const depth = current.depth + 1;
    if (depth > maximumScanPredicateDepth) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Scan filter exceeds the maximum depth',
      );
    }
    const previousDepth = visitedDepth.get(current.value);
    if (previousDepth !== undefined && previousDepth >= depth) {
      continue;
    }
    visitedDepth.set(current.value, depth);
    for (const child of childValues(current.value)) {
      if (child !== null && typeof child === 'object') {
        pending.push({ value: child, depth });
      }
    }
  }
}
