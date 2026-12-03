import { IcebergError } from '../../../errors.js';

export class ParquetPageLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor(
    resource: string,
    actual: number,
    limit: number,
    column: string,
  ) {
    super(
      'DATA_SIZE_LIMIT',
      `Parquet page limit exceeded for ${resource} in column ${column} ` +
        `(${actual}, limit ${limit})`,
    );
  }
}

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
