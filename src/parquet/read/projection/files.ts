import { IcebergError } from '../../../errors.js';
import { fileFields } from '../../../values/file-value.js';
import type { Field } from '../../../metadata/index.js';
import type { SchemaTree } from '../../types.js';
import { storedParquetType } from '../file/layout.js';

export function projectedFileFields(source: SchemaTree): Field[] {
  const { field_id: id, logical_type: logicalType, type, name } =
    source.element;
  if (
    logicalType?.type !== 'FILE' ||
    type !== undefined ||
    id === undefined ||
    !source.children.length
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Expected Parquet FILE group for ${name}`,
    );
  }
  const fields = fileFields(id);
  for (const child of source.children) {
    const field = fields.find((item) => item.id === child.element.field_id);
    if (
      !field ||
      child.element.name !== field.name ||
      child.element.repetition_type !== 'OPTIONAL' ||
      storedParquetType(source, [field.id]) !== field.type
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid Parquet FILE sub-field ${child.element.name}`,
      );
    }
  }
  return fields;
}
