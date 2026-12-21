import { IcebergError } from '../../errors.js';
import { legacyPartitionFieldIdStart } from '../../partition/field-ids.js';
import { validateSpec } from '../../partition/spec.js';
import { columnPath } from '../schema/fields.js';
import { cloneSchema } from '../schema/schema.js';
import { requiresJavaCompatibleTruncate } from './layout.js';
import type { ColumnReference } from '../schema/fields.js';
import type {
  FormatVersion, PartitionFieldInput, PartitionSpec, Schema, SchemaInput,
  TableMetadata,
}
  from '../types.js';

export type BuiltInPartitionTransform =
  | 'identity'
  | 'year'
  | 'month'
  | 'day'
  | 'hour'
  | 'void'
  | `bucket[${number}]` | `truncate[${number}]`;

export interface PartitionDefinition {
  column: ColumnReference;
  transform: BuiltInPartitionTransform;
  name?: string;
}

export type PartitionFieldUpdate = PartitionFieldInput | PartitionDefinition;

function partition(
  column: ColumnReference, transform: BuiltInPartitionTransform, name?: string,
): PartitionDefinition {
  return { column, transform, ...(name !== undefined && { name }) };
}

export function day(
  column: ColumnReference, name?: string,
): PartitionDefinition {
  return partition(column, 'day', name);
}

export function identity(
  column: ColumnReference, name?: string,
): PartitionDefinition {
  return partition(column, 'identity', name);
}

export function year(
  column: ColumnReference, name?: string,
): PartitionDefinition {
  return partition(column, 'year', name);
}

export function month(
  column: ColumnReference, name?: string,
): PartitionDefinition {
  return partition(column, 'month', name);
}

export function hour(
  column: ColumnReference, name?: string,
): PartitionDefinition {
  return partition(column, 'hour', name);
}

export function voidTransform(
  column: ColumnReference, name?: string,
): PartitionDefinition {
  return partition(column, 'void', name);
}

export function bucket(
  column: ColumnReference, count: number, name?: string,
): PartitionDefinition {
  return partition(column, `bucket[${count}]`, name);
}

export function truncate(
  column: ColumnReference, width: number, name?: string,
): PartitionDefinition {
  return partition(column, `truncate[${width}]`, name);
}

export function partitionBy(
  schema: SchemaInput,
  definitions: readonly PartitionDefinition[],
  { formatVersion = 2, properties }: {
    formatVersion?: FormatVersion;
    properties?: TableMetadata['properties'];
  } = {},
): PartitionSpec {
  const sourceSchema = cloneSchema(schema);
  const spec: PartitionSpec = {
    'spec-id': 0,
    fields: definitions.map((definition, index) => ({
      ...resolvePartitionDefinition(sourceSchema, definition),
      'field-id': legacyPartitionFieldIdStart + index,
    })),
  };
  validateSpec(sourceSchema, spec, formatVersion, false, undefined,
    requiresJavaCompatibleTruncate({
      'format-version': formatVersion, ...(properties && { properties }),
    }),
  );
  return spec;
}

export function resolvePartitionDefinition(
  schema: Schema,
  { column, transform, name }: PartitionDefinition,
): PartitionFieldInput {
  const path = columnPath(schema.fields, column);
  const source = path?.at(-1);
  if (!path || !source) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Unknown partition column ${column}`,
    );
  }
  const columnName = path.map((field) => field.name).join('.');
  const transformName = transform.split('[', 1)[0];
  const suffix = transformName === 'truncate' ? 'trunc' : transformName;
  return {
    'source-id': source.id,
    transform,
    name: name ?? (transform === 'identity'
      ? columnName
      : `${columnName}_${suffix}`),
  };
}
