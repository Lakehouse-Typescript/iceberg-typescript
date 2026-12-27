import { INT_MAX } from '../metadata/schema/values.js';
import { IcebergError } from '../errors.js';
import { valueForWrite } from '../metadata/schema/field-values.js';
import { fieldPath } from '../metadata/schema/fields.js';
import type { Partition } from '../manifests/index.js';
import type { Row } from '../rows/index.js';
import {
  singleTransformSource,
  specsFor,
  transformSourceIds,
} from '../metadata/index.js';
import type {
  DeepReadonly,
  FormatVersion,
  PartitionField,
  PartitionSpec,
  Schema,
  TableMetadata,
} from '../metadata/index.js';
import { bindRuntimeTransform } from './runtime-transform.js';
import type { TransformResolver } from './runtime-transform.js';
import { legacyPartitionFieldIdStart } from './field-ids.js';
import {
  validatePartitionNames, validatePartitionWrite,
} from '../metadata/partitioning/layout.js';
import {
  applyTransform,
  isKnownTransform,
  partitionParameter,
  primitiveValue,
  transformType,
} from '../values/index.js';
import { bucketIndex } from '../values/partition.js';
import { bindDateTransform } from '../values/temporal.js';

export function partitionReaders(
  schema: Schema,
  spec: PartitionSpec,
  readSource: typeof valueForWrite,
  resolve?: TransformResolver,
) {
  return spec.fields.map((partition) => {
    const parameter = partitionParameter(partition.transform);
    if (!parameter) {
      const { name } = partition;
      const binding = bindRuntimeTransform(schema, partition, resolve);
      return {
        name,
        read: (row: Row) => binding.read(row, readSource),
      };
    }
    const sourceId = singleTransformSource(partition);
    const path = fieldPath(schema.fields, sourceId);
    const field = path?.at(-1);
    const { name, transform } = partition;
    if (transform === 'void') {
      return { name, read: (): null => null };
    }
    if (!path || !field) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid partition source ID ${sourceId}`,
      );
    }
    const type = field.type;
    transformType(transform, type);
    if (parameter.kind === 'bucket' && typeof type === 'string') {
      const { width } = parameter;
      return {
        name,
        read(row: Row) {
          const value = readSource(row, path);
          return value == null ? null : bucketIndex(type, value, width);
        },
      };
    }
    const dateTransform = bindDateTransform(transform, type);
    if (dateTransform) {
      return {
        name,
        read: (row: Row) => dateTransform(readSource(row, path)),
      };
    }
    const read =
      transform === 'identity' && typeof type === 'string'
        ? (row: Row) => {
            const value = readSource(row, path);
            return value == null ? null : primitiveValue(type, value);
          }
        : (row: Row) =>
            applyTransform(transform, type, readSource(row, path));
    return { name, read };
  });
}

export function rowPartitioner(
  schema: Schema,
  spec: PartitionSpec,
  readSource: typeof valueForWrite = valueForWrite,
  resolve?: TransformResolver,
): (row: Row) => Partition {
  const fields = partitionReaders(schema, spec, readSource, resolve);
  return (row) =>
    Object.fromEntries(fields.map(({ name, read }) => [name, read(row)]));
}

export function validateSpec(
  schema: Schema,
  spec: PartitionSpec,
  version: FormatVersion,
  retainUnknown = false,
  resolve?: TransformResolver,
  javaCompatible = false,
): void {
  if (
    !Number.isInteger(spec['spec-id']) ||
    spec['spec-id'] < 0 ||
    spec['spec-id'] > INT_MAX
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid partition spec ID');
  }
  if (spec.fields.length === 0) {
    return;
  }
  validatePartitionNames(schema, [spec]);
  const ids = new Set<number>();
  const names = new Set<string>();
  const bindable: PartitionField[] = [];
  for (const [fieldIndex, field] of spec.fields.entries()) {
    const id = field['field-id'];
    if (
      typeof field.name !== 'string' ||
      !field.name ||
      names.has(field.name) ||
      !Number.isInteger(id) ||
      id < legacyPartitionFieldIdStart ||
      id > INT_MAX ||
      ids.has(id) ||
      (version === 1 && id !== legacyPartitionFieldIdStart + fieldIndex)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid partition field ${field.name} (ID ${id})`,
      );
    }
    ids.add(id);
    names.add(field.name);
    if (
      !retainUnknown ||
      isKnownTransform(field.transform) ||
      resolve !== undefined
    ) {
      bindable.push(field);
    } else if (
      !transformSourceIds(field).every(
        (source) =>
          typeof fieldPath(schema.fields, source)?.at(-1)?.type === 'string',
      )
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing or invalid source column for partition transform ${field
          .transform}`,
      );
    }
  }
  rowPartitioner(
    schema,
    { ...spec, fields: bindable },
    valueForWrite,
    version >= 3 ? resolve : undefined,
  );
  if (!retainUnknown) {
    validatePartitionWrite(schema, spec, version, undefined, javaCompatible);
  }
}

export function defaultPartitionSpec(metadata: TableMetadata): PartitionSpec;
export function defaultPartitionSpec(
  metadata: DeepReadonly<TableMetadata>,
): DeepReadonly<PartitionSpec>;
export function defaultPartitionSpec(
  metadata: TableMetadata | DeepReadonly<TableMetadata>,
): PartitionSpec | DeepReadonly<PartitionSpec> {
  const id = metadata['default-spec-id'] ?? 0;
  const spec = specsFor(metadata).find((item) => item['spec-id'] === id);
  if (!spec) {
    throw new IcebergError('INVALID_METADATA', `Missing partition spec ${id}`);
  }
  return spec;
}
