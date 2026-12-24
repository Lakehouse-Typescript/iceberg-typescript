import { decimalParts } from '../../../metadata/schema/schema.js';
import type { Field } from '../../../metadata/index.js';
import type { FlatColumn } from '../flat-rows/types.js';

export function isFlatParquetField(
  field: Field,
): field is FlatColumn['field'] {
  switch (field.type) {
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
    case 'string':
      return true;
    default:
      return typeof field.type === 'string' &&
        decimalParts(field.type) !== undefined;
  }
}
