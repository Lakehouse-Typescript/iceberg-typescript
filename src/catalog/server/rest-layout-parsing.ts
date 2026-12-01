import { IcebergError } from '../../errors.js';
import { integer, object, string } from '../../metadata/values.js';
import type {
  PartitionField,
  PartitionSpec,
  SortField,
  SortOrder,
  TransformSource,
} from '../../metadata/types.js';

function integerArray(value: unknown, label: string): number[] {
  if (!Array.isArray(value)) {
    throw new IcebergError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  const values: unknown[] = value;
  return values.map((part) => integer(part, label));
}

function transformSource(
  source: Record<string, unknown>,
  label: string,
): TransformSource {
  if (source['source-ids'] !== undefined) {
    if (source['source-id'] !== undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Expected one source form for ${label}`,
      );
    }
    return {
      'source-ids': integerArray(source['source-ids'], `${label} source IDs`),
    };
  }
  return { 'source-id': integer(source['source-id'], `${label} source ID`) };
}

export function parsePartitionSpec(value: unknown): PartitionSpec {
  const source = object(value, 'partition spec');
  if (!Array.isArray(source.fields)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid partition spec');
  }
  const rawFields: unknown[] = source.fields;
  const fields: PartitionField[] = rawFields.map((raw) => {
    const field = object(raw, 'partition field');
    return {
      ...transformSource(field, 'partition field'),
      'field-id': integer(field['field-id'], 'partition field ID'),
      name: string(field.name, 'partition field name'),
      transform: string(field.transform, 'partition transform'),
    };
  });
  return { 'spec-id': integer(source['spec-id'], 'partition spec ID'), fields };
}

export function parseSortOrder(value: unknown): SortOrder {
  const source = object(value, 'sort order');
  if (!Array.isArray(source.fields)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid sort order');
  }
  const rawFields: unknown[] = source.fields;
  const fields: SortField[] = rawFields.map((raw) => {
    const field = object(raw, 'sort field');
    const direction = field.direction;
    if (direction !== 'asc' && direction !== 'desc') {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid sort direction');
    }
    const nullOrder = field['null-order'];
    if (nullOrder !== 'nulls-first' && nullOrder !== 'nulls-last') {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid sort null order');
    }
    return {
      ...transformSource(field, 'sort field'),
      transform: string(field.transform, 'sort transform'),
      direction,
      'null-order': nullOrder,
    };
  });
  return { 'order-id': integer(source['order-id'], 'sort order ID'), fields };
}
