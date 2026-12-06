import { catalogError } from '../errors.js';

export function nonNegativeSafeInteger(
  value: unknown,
  label: string,
): number {
  let numeric: number;
  if (typeof value === 'bigint') {
    numeric = Number(value);
  } else if (typeof value === 'string' && /^\d+$/u.test(value)) {
    numeric = Number(value);
  } else if (typeof value === 'number') {
    numeric = value;
  } else {
    throw catalogError('INVALID_METADATA', 'Invalid ' + label);
  }
  if (!Number.isSafeInteger(numeric) || numeric < 0) {
    throw catalogError('INVALID_METADATA', 'Invalid ' + label);
  }
  return numeric;
}
