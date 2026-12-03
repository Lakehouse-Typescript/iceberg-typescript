import {
  WRITE_FORMAT, DELETE_FORMAT, DEFAULT_WRITE_FORMAT,
} from '../table/properties.js';
import { isWriteFormat } from '../io/files/formats.js';
import type { IcebergType, TableMetadata, PartitionSpec, Schema }
  from '../metadata/index.js';
import { IcebergError } from '../errors.js';
import { retainedSchemaForPartitionSpec } from '../manifests/index.js';
import type { WriteFormat } from './types.js';

export { writeFileFormat } from '../io/files/formats.js';

function needsAvroForUnknown(type: IcebergType): boolean {
  if (typeof type === 'string') {
    return false;
  }
  switch (type.type) {
    case 'struct':
      return type.fields.every((field) => field.type === 'unknown') ||
        type.fields.some((field) => needsAvroForUnknown(field.type));
    case 'list':
      return type.element === 'unknown' || needsAvroForUnknown(type.element);
    case 'map':
      return type.value === 'unknown' ||
        needsAvroForUnknown(type.key) || needsAvroForUnknown(type.value);
  }
}

export function dataFormat(
  metadata: TableMetadata,
  schema: Schema,
  value?: WriteFormat,
): WriteFormat {
  const configured = metadata.properties?.[WRITE_FORMAT];
  const format =
    value ??
    configured?.toLowerCase() ??
    (metadata['format-version'] >= 3 && needsAvroForUnknown(schema)
      ? 'avro' : DEFAULT_WRITE_FORMAT);
  if (!isWriteFormat(format)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported write format ${format}`,
    );
  }
  return format;
}

export function deleteFileFormat(
  metadata: TableMetadata,
  value?: WriteFormat,
): WriteFormat {
  const data = (
    metadata.properties?.[WRITE_FORMAT] ?? DEFAULT_WRITE_FORMAT
  ).toLowerCase();
  const format =
    value ??
    metadata.properties?.[DELETE_FORMAT]?.toLowerCase() ??
    data;
  if (!isWriteFormat(format)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported delete file format ${format}`,
    );
  }
  return format;
}

export function schemaForPartitionSpec(
  table: TableMetadata,
  spec: PartitionSpec,
): Schema {
  const schema = retainedSchemaForPartitionSpec(table, spec);
  if (!schema) {
    throw new IcebergError(
      'INVALID_METADATA',
      `No schema contains the sources for partition spec ${spec['spec-id']}`,
    );
  }
  return schema;
}
