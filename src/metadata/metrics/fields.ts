import { IcebergError, invalidMetadata } from '../../errors.js';
import { legacyPartitionFieldIdStart } from '../../partition/field-ids.js';
import {
  INT_MAX,
  array,
  integer,
  MAX_USER_FIELD_ID,
  object,
  string,
} from '../schema/values.js';
import {
  indexSchema,
  isIcebergPrimitive,
  schemaFor,
} from '../schema/schema.js';
import { specsFor, transformSourceIds } from '../partitioning/layout.js';
import type { Field, Primitive, Schema, TableMetadata } from '../index.js';
import { validateStoredValue } from '../../expressions/stored-expression.js';
import { bindRuntimeTransform } from '../../partition/runtime-transform.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import {
  allowsPrimitivePromotion,
  isKnownTransform,
  transformType,
} from '../../values/index.js';

export interface StatsOnlyField {
  'field-id': number;
  type: string;
  'data-type'?: string;
  'partition-field-id'?: number;
  expr?: unknown;
}

export type StatsOnlyFieldInput =
  | { type: 'partition-value'; 'partition-field-id': number }
  | { type: 'expr-value'; 'data-type': Primitive; expr: unknown };

export function validateStatsOnlyFields(
  table: TableMetadata,
  index: (schema: Schema) => ReadonlyMap<number, Field> = indexSchema,
): void {
  if (table['stats-fields'] === undefined) {
    return;
  }
  if (table['format-version'] < 3) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Stats-only fields require Iceberg format version 3 or later',
    );
  }
  const schemas = table.schemas ?? [schemaFor(table)];
  const ids = new Set(
    schemas.flatMap((schema) => [...index(schema).keys()]),
  );
  for (const input of array(table['stats-fields'], 'stats-only fields')) {
    const field = object(input, 'stats-only field');
    const id = integer(field['field-id'], 'stats-only field ID');
    if (
      id <= 0 ||
      id > table['last-column-id'] ||
      id > MAX_USER_FIELD_ID ||
      ids.has(id)
    ) {
      invalidMetadata(`Invalid or duplicate stats-only field ID ${id}`);
    }
    ids.add(id);
    const kind = string(field.type, 'stats-only field type');
    if (kind === 'partition-value') {
      const partition = integer(
        field['partition-field-id'],
        'stats-only partition field ID',
      );
      if (
        partition < legacyPartitionFieldIdStart ||
        partition > INT_MAX ||
        field['data-type'] !== undefined
      ) {
        invalidMetadata('Invalid partition-value stats field');
      }
    } else if (kind === 'expr-value') {
      const type = string(field['data-type'], 'stats-only data type');
      if (!isIcebergPrimitive(type)) {
        invalidMetadata(`Invalid stats-only data type ${type}`);
      }
      validateStoredValue(field.expr, (reference) => {
        if (reference <= 0 || reference > MAX_USER_FIELD_ID) {
          invalidMetadata(
            `Invalid stats-only expression reference ${reference}`,
          );
        }
      });
    }
  }
}

export function appendStatsOnlyFields(
  table: TableMetadata,
  definitions: readonly StatsOnlyFieldInput[],
): TableMetadata {
  if (!definitions.length) {
    return table;
  }
  let id = table['last-column-id'];
  const fields = definitions.map((definition) => ({
    ...structuredClone(definition),
    'field-id': ++id,
  }));
  const result = {
    ...table,
    'last-column-id': id,
    'stats-fields': [...(table['stats-fields'] ?? []), ...fields],
  };
  validateStatsOnlyFields(result);
  return result;
}

export function statsOnlyFieldType(
  table: TableMetadata,
  field: StatsOnlyField,
  resolve?: TransformResolver,
): Primitive | undefined {
  const declared = field['data-type'];
  if (declared !== undefined && isIcebergPrimitive(declared)) {
    return declared;
  }
  if (field.type !== 'partition-value') {
    return;
  }
  const partition = specsFor(table)
    .flatMap((spec) => spec.fields)
    .find(
      (candidate) =>
        candidate['field-id'] === field['partition-field-id'] &&
        candidate.transform !== 'void',
    );
  if (!partition) {
    return;
  }
  const builtIn = isKnownTransform(partition.transform);
  const sources = transformSourceIds(partition);
  const source = sources[0];
  if (
    source === undefined ||
    (builtIn && sources.length !== 1) ||
    (!builtIn && !resolve)
  ) {
    return;
  }
  let result: Primitive | undefined;
  for (const schema of table.schemas ?? [schemaFor(table)]) {
    try {
      const type = indexSchema(schema).get(source)?.type;
      if (type === undefined) {
        continue;
      }
      const derived = builtIn
        ? transformType(partition.transform, type)
        : bindRuntimeTransform(schema, partition, resolve).type;
      if (
        result === undefined ||
        allowsPrimitivePromotion(result, derived, table['format-version'])
      ) {
        result = derived;
      } else if (
        !allowsPrimitivePromotion(derived, result, table['format-version'])
      ) {
        return;
      }
    } catch {
      // Older schemas may not have had a compatible source type.
    }
  }
  return result;
}
