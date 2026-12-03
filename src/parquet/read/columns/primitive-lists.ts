import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import type { ParquetLevelSegment } from '../values/nested.js';

export function indexParquetLists(
  { rowStart, rowEnd, pages }: ParquetLevelSegment,
  definition: number,
  elementLevel: number,
  nullable: boolean,
  nullableItem: boolean,
): (row: number) => unknown[] | null {
  const count = rowEnd - rowStart;
  const offsets = new Uint32Array(count + 1);
  const nulls = nullable ? new Uint8Array(count) : undefined;
  const length = pages.reduce((total, page) => total + page.count, 0);
  const values = new Array<unknown>(length);
  let size = 0;
  let hasItems = false;
  let row = 0;
  const minimum = definition - Number(nullable);
  for (const page of pages) {
    const { definitions, repetitions } = page;
    if (!definitions || !repetitions) {
      throw new IcebergError('CORRUPT_DATA', 'Missing Parquet list levels');
    }
    let physical = 0;
    for (let index = 0; index < page.count; index++) {
      const level = requiredValue(
        definitions[index],
        "indexParquetLists definitions element",
      );
      const repetition = requiredValue(
        repetitions[index],
        "indexParquetLists repetitions element",
      );
      if (repetition === 0) {
        if (row >= count || level < minimum) {
          throw new IcebergError(
            'CORRUPT_DATA', 'Inconsistent Parquet definition levels',
          );
        }
        offsets[row] = size;
        if (nulls && level < definition) {
          nulls[row] = 1;
        }
        row++;
        hasItems = level > definition;
        if (!hasItems) {
          continue;
        }
      } else if (repetition !== 1 || !hasItems) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid Parquet repeated item boundary',
        );
      }
      if (level === elementLevel) {
        values[size++] = page.values[physical++];
      } else if (nullableItem && level === elementLevel - 1) {
        values[size++] = null;
      } else {
        throw new IcebergError(
          'CORRUPT_DATA', 'Invalid Parquet leaf definition level',
        );
      }
    }
  }
  if (row !== count) {
    throw new IcebergError(
      'CORRUPT_DATA', 'Unexpected Parquet list row coverage',
    );
  }
  offsets[count] = size;
  return (index) => {
    if (nulls?.[index]) {
      return null;
    }
    const start = requiredValue(
      offsets[index],
      "indexParquetLists offsets boundary",
    );
    const end = requiredValue(
      offsets[index + 1],
      "indexParquetLists offsets boundary",
    );
    switch (end - start) {
      case 0:
        return [];
      case 1:
        return [values[start]];
      case 2:
        return [values[start], values[start + 1]];
      case 3:
        return [values[start], values[start + 1], values[start + 2]];
      default:
        return values.slice(start, end);
    }
  };
}
