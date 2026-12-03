import type { SchemaElement } from '../../types.js';

function rawPayload(field: SchemaElement): SchemaElement {
  const logical = field.logical_type?.type;
  if (
    logical !== 'VARIANT' &&
    logical !== 'GEOMETRY' &&
    logical !== 'GEOGRAPHY'
  ) {
    return field;
  }
  const { logical_type: _logical, ...physical } = field;
  return physical;
}

export function parquetDecoderElement(field: SchemaElement): SchemaElement {
  const logical = field.logical_type?.type;
  if (logical === 'LIST' && !field.converted_type) {
    return { ...field, converted_type: 'LIST' };
  }
  // Decimal conversion belongs to the requested schema.
  if (logical === 'DECIMAL' || field.converted_type === 'DECIMAL') {
    const {
      converted_type: _converted,
      logical_type: _logical,
      ...raw
    } = field;
    return raw;
  }
  return rawPayload(field);
}
