import { catalogError } from '../../errors.js';
import { isValidPageSize } from '../../page-size.js';

const maxManagementPageSize = 1000;

export function parseManagementPageSize(
  value: string | null,
  errorMessage: string,
  defaultValue = 100,
): number {
  if (value === null) {
    return defaultValue;
  }
  if (!/^\d+$/u.test(value)) {
    throw catalogError('INVALID_ARGUMENT', errorMessage);
  }
  const pageSize = Number(value);
  if (!isValidPageSize(pageSize, maxManagementPageSize)) {
    throw catalogError('INVALID_ARGUMENT', errorMessage);
  }
  return pageSize;
}
