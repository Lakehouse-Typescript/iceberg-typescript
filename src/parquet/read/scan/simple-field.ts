import type { Field } from '../../../metadata/index.js';
import { parquetDecodedPrimitive } from '../../format.js';
import type { SchemaElement } from '../../types.js';

export function simpleParquetField(field: Field, element: SchemaElement) {
  if (!element.type || element.repetition_type === 'REPEATED') {
    return false;
  }
  const logical = element.logical_type?.type;
  const converted = element.converted_type;
  if (field.type === 'string' && element.type === 'BYTE_ARRAY') {
    return (logical === 'STRING' || converted === 'UTF8') &&
      (logical === undefined || logical === 'STRING') &&
      (converted === undefined || converted === 'UTF8');
  }
  return !element.logical_type && !element.converted_type &&
    parquetDecodedPrimitive(element.type) === field.type;
}
