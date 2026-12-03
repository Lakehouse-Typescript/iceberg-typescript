import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import type { LevelValues } from '../encoding/levels.js';
import type { DecodedPage } from './data-page.js';

export function parquetStructParentValidity(
  definitions: LevelValues,
  count: number,
): Uint8Array {
  const validity = new Uint8Array(Math.ceil(count / 8));
  for (let index = 0; index < count; index++) {
    if (definitions[index]) {
      const byte = index >>> 3;
      validity[byte] = requiredValue(
        validity[byte],
        "parquetStructParentValidity validity element",
      ) | (1 << (index & 7));
    }
  }
  return validity;
}

export function expandParquetNulls(
  { values, count, definitions, convert }: DecodedPage,
  definition: number,
): unknown[] {
  if (!definitions) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing Parquet definition levels for null values',
    );
  }
  const result = new Array<unknown>(count);
  let index = 0;
  if (convert) {
    for (let entry = 0; entry < count; entry++) {
      result[entry] = definitions[entry] === definition
        ? convert(values[index++])
        : null;
    }
  } else {
    for (let entry = 0; entry < count; entry++) {
      result[entry] = definitions[entry] === definition
        ? values[index++]
        : null;
    }
  }
  return result;
}
