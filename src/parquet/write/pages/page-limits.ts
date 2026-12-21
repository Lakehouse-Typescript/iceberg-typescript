import { ParquetPageLimitError } from '../../../error-definitions.js';
export { ParquetPageLimitError } from '../../../error-definitions.js';

export function checkParquetPageLimit(
  actual: number,
  limit: number,
  resource: string,
  column: string,
): void {
  if (actual > limit) {
    throw new ParquetPageLimitError(resource, actual, limit, column);
  }
}
