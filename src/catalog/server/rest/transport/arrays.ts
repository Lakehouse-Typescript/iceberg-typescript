import { catalogError } from '../../../errors.js';
import { integer } from '../../../../metadata/schema/values.js';

export function integerArray(value: unknown, label: string): number[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  const values: unknown[] = value;
  return values.map((part) => integer(part, label));
}
