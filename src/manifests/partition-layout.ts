import type {
  DeepReadonly,
  Field,
  Schema,
  PartitionSpec,
  TableMetadata,
  Primitive,
} from '../metadata/index.js';
import {
  transformSourceIds,
  singleTransformSource,
} from '../metadata/partitioning/layout.js';
import { schemaFor, indexSchema } from '../metadata/schema/schema.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import {
  isKnownTransform,
  transformType,
  allowsPrimitivePromotion,
} from '../values/index.js';
import { bindRuntimeTransform } from '../partition/runtime-transform.js';
import { IcebergError } from '../errors.js';

export function hasPartitionSources(
  schema: Schema | DeepReadonly<Schema>,
  spec: PartitionSpec | DeepReadonly<PartitionSpec>,
): boolean {
  return spec.fields.every(
    (field) =>
      field.transform === 'void' ||
      transformSourceIds(field).every((source) =>
        hasFieldId(schema.fields, source),
      ),
  );
}

function hasFieldId(
  fields: readonly (Field | DeepReadonly<Field>)[],
  id: number,
): boolean {
  for (const field of fields) {
    if (field.id === id) {
      return true;
    }
    const type = field.type;
    if (
      typeof type !== 'string' &&
      type.type === 'struct' &&
      hasFieldId(type.fields, id)
    ) {
      return true;
    }
  }
  return false;
}

export function retainedSchemaForPartitionSpec(
  table: TableMetadata,
  spec: PartitionSpec,
): Schema | undefined;
export function retainedSchemaForPartitionSpec(
  table: DeepReadonly<TableMetadata>,
  spec: DeepReadonly<PartitionSpec>,
): DeepReadonly<Schema> | undefined;
export function retainedSchemaForPartitionSpec(
  table: TableMetadata | DeepReadonly<TableMetadata>,
  spec: PartitionSpec | DeepReadonly<PartitionSpec>,
): Schema | DeepReadonly<Schema> | undefined {
  return [schemaFor(table), ...(table.schemas ?? []).toReversed()].find(
    (schema) => hasPartitionSources(schema, spec),
  );
}

export function partitionTypes(
  schema: Schema,
  spec: PartitionSpec,
  resolve?: TransformResolver,
  fields: ReadonlyMap<number, Field> = indexSchema(schema),
): Map<string, Primitive> {
  return new Map(
    spec.fields.map((field) => {
      if (resolve && !isKnownTransform(field.transform)) {
        return [field.name, bindRuntimeTransform(schema, field, resolve).type];
      }
      const sourceId = singleTransformSource(field);
      const source = fields.get(sourceId);
      if (!source && field.transform !== 'void') {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing partition source ID ${sourceId}`,
        );
      }
      return [
        field.name,
        transformType(field.transform, source?.type ?? 'int'),
      ];
    }),
  );
}

export function validateRuntimePartitionLayout(
  schema: Schema,
  spec: PartitionSpec,
  types: ReadonlyMap<string, Primitive>,
  resolve?: TransformResolver,
): void {
  for (const field of spec.fields) {
    if (isKnownTransform(field.transform)) {
      continue;
    }
    if (!resolve) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Cannot add files under a partition spec with unfamiliar transforms',
      );
    }
    const expected = bindRuntimeTransform(schema, field, resolve).type;
    const stored = types.get(field.name);
    if (
      stored === undefined ||
      !allowsPrimitivePromotion(stored, expected, 2) ||
      !allowsPrimitivePromotion(expected, stored, 2)
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Incompatible stored partition type for transform ${field.transform}`,
      );
    }
  }
}
