import { IcebergError } from '../../../errors.js';
import { jsonDefault } from '../../../metadata/field-values.js';
import {
  partitionTypes,
  retainedSchemaForPartitionSpec,
  type Partition,
} from '../../../manifests/index.js';
import {
  indexSchema,
  integer,
  isUnpartitioned,
  object,
  schemaFor,
  partitionSpecsById,
  transformSourceIds,
  type PartitionSpec,
  type Primitive,
  type TableMetadata,
} from '../../../metadata/index.js';
import {
  isKnownTransform,
  partitionTypeMayWiden,
} from '../../../values/index.js';

function recoverPartitionTypes(
  table: TableMetadata,
  spec: PartitionSpec,
  currentFields: ReturnType<typeof indexSchema>,
): Map<string, Primitive> {
  const known = {
    ...spec,
    fields: spec.fields.filter(({ transform }) => isKnownTransform(transform)),
  };
  const retained = retainedSchemaForPartitionSpec(table, known);
  const types = retained
    ? partitionTypes(retained, known)
    : recoverIndividualTypes(table, known);
  for (const field of known.fields) {
    const type = types.get(field.name);
    if (
      type !== undefined &&
      partitionTypeMayWiden(field.transform, type) &&
      transformSourceIds(field).some((id) => !currentFields.has(id))
    ) {
      // A retained snapshot can supply an older, narrower schema than the
      // planned file.
      types.delete(field.name);
    }
  }
  return types;
}

function recoverIndividualTypes(
  table: TableMetadata,
  spec: PartitionSpec,
): Map<string, Primitive> {
  const types = new Map<string, Primitive>();
  for (const field of spec.fields) {
    const single = { ...spec, fields: [field] };
    const sourceSchema = retainedSchemaForPartitionSpec(table, single);
    if (!sourceSchema) {
      continue;
    }
    for (const [name, type] of partitionTypes(sourceSchema, single)) {
      types.set(name, type);
    }
  }
  return types;
}

function readPartition(
  tuple: unknown,
  spec: PartitionSpec,
  types: ReadonlyMap<string, Primitive>,
): Partition {
  const positional: readonly unknown[] | undefined = Array.isArray(tuple)
    ? tuple
    : undefined;
  if (
    positional &&
    positional.length !== spec.fields.length &&
    !(positional.length === 0 && isUnpartitioned(spec))
  ) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Invalid scan partition tuple',
    );
  }
  const keyed = positional ? undefined : object(tuple, 'scan partition');
  return Object.fromEntries(
    spec.fields.map((field, i) => {
      const raw =
        (positional ? positional[i] : keyed?.[String(field['field-id'])]) ??
        null;
      const type = types.get(field.name);
      if (type !== undefined) {
        return [field.name, jsonDefault(type, raw)];
      }
      // The server already scoped delete files. Preserve unfamiliar partition
      // values as sent.
      if (
        raw !== null &&
        !['boolean', 'number', 'bigint', 'string'].includes(typeof raw)
      ) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'Invalid scan partition value',
        );
      }
      return [field.name, raw];
    }),
  );
}

export function scanPartitionReader(table: TableMetadata) {
  const specs = partitionSpecsById(table);
  const currentFields = indexSchema(schemaFor(table));
  const typesBySpec = new Map<number, ReturnType<typeof partitionTypes>>();
  return (wire: Record<string, unknown>) => {
    const specId = integer(wire['spec-id'], 'scan spec ID');
    const spec = specs.get(specId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        `Unknown scan partition spec ${specId}`,
      );
    }
    let types = typesBySpec.get(specId);
    if (!types) {
      types = recoverPartitionTypes(table, spec, currentFields);
      typesBySpec.set(specId, types);
    }
    const partition = readPartition(wire.partition ?? [], spec, types);
    return { specId, partition };
  };
}
