import type {
  Schema,
  PartitionSpec,
  TableMetadata,
  Primitive,
  Field,
} from '../metadata/index.js';
import {
  transformSourceIds,
  singleTransformSource,
} from '../metadata/layout.js';
import { schemaFor, indexSchema } from '../metadata/schema.js';
import { fieldPath } from '../metadata/fields.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import {
  isKnownTransform,
  transformType,
  allowsPrimitivePromotion,
} from '../values/index.js';
import { bindRuntimeTransform } from '../partition/runtime-transform.js';
import { IcebergError } from '../errors.js';

export function hasPartitionSources(
  schema: Schema,
  spec: PartitionSpec,
): boolean {
  return spec.fields.every(
    (field) =>
      field.transform === 'void' ||
      transformSourceIds(field).every((source) =>
        fieldPath(schema.fields, source),
      ),
  );
}

export function retainedSchemaForPartitionSpec(
  table: TableMetadata,
  spec: PartitionSpec,
): Schema | undefined {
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
