import type { Field } from '../../../metadata/index.js';
import type { RowGroup, SchemaElement } from '../../types.js';
import type { FlatParquetRange } from '../pages/index.js';
import { simpleParquetField } from './simple-field.js';

export function smallFlatRanges(
  stored: readonly (SchemaElement | undefined)[],
  fields: readonly (Field | undefined)[],
  group: RowGroup,
  count: number,
  byteLength: number,
): FlatParquetRange[] | undefined {
  const ranges: FlatParquetRange[] = [];
  const limit = BigInt(byteLength);
  let previousEnd = 4n;
  for (const [index, field] of fields.entries()) {
    if (!field) {
      continue;
    }
    const element = stored[index];
    const chunk = group.columns[index];
    const column = chunk?.meta_data;
    if (!element || element.num_children || element.field_id !== field.id ||
      element.name !== field.name || !simpleParquetField(field, element) ||
      (field.required && element.repetition_type !== 'REQUIRED') ||
      !column || column.type !== element.type ||
      chunk.file_path || chunk.encrypted_column_metadata ||
      column.path_in_schema.length !== 1 ||
      column.path_in_schema[0] !== field.name) {
      return;
    }
    const offset = column.dictionary_page_offset || column.data_page_offset;
    const end = offset + column.total_compressed_size;
    if (offset < previousEnd || end < offset || end > limit) {
      return;
    }
    ranges.push({
      offset: Number(offset), end: Number(end),
      rowStart: 0, rowEnd: count, column, element,
    });
    previousEnd = end;
  }
  return ranges;
}
