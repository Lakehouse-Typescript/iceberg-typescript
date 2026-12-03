import type { PartitionSpec, Primitive, Schema, TableMetadata }
  from '../../metadata/index.js';
import { validateSchema } from '../../metadata/schema/schema.js';
import { INT_MAX, object, integer } from '../../metadata/schema/values.js';
import { partitionTransformKey, specsFor, transformSourceIds }
  from '../../metadata/partitioning/layout.js';
import { parseIcebergJson } from '../../metadata/json.js';
import { binary, formatUuid, formatDecimal, signedValue }
  from '../../values/index.js';
import { IcebergError } from '../../errors.js';
import type { AvroSchema, AvroNode, AvroContainer } from '../../avro/index.js';
import { avroNodeResolver } from '../../avro/schema/index.js';
import { avroDecimalScale, avroDecimalType, avroPrimitiveType }
  from '../../avro/schema/primitive-type.js';
import { avroRecordFieldIndex } from '../../avro/records/schema.js';
import { manifestField } from '../wire.js';
import { entryFieldIds, fileFieldIds, partitionFieldIds } from './field-ids.js';
import type { HistoricalPartitionLayout } from '../model.js';
import { legacyPartitionFieldIdStart } from '../../partition/field-ids.js';

const manifestSchemaResolvers = new WeakMap<
  Exclude<AvroSchema, string>,
  ReturnType<typeof avroNodeResolver>
>();

export function manifestSchemaResolver(
  schema: AvroSchema,
): ReturnType<typeof avroNodeResolver> {
  if (typeof schema === 'string') {
    return avroNodeResolver(schema);
  }
  let resolve = manifestSchemaResolvers.get(schema);
  if (!resolve) {
    resolve = avroNodeResolver(schema);
    manifestSchemaResolvers.set(schema, resolve);
  }
  return resolve;
}

export function avroManifestSpecId(
  metadata: AvroContainer['metadata'],
): number | undefined {
  const raw = metadata['partition-spec-id']?.toString('utf8');
  if (raw === undefined) {
    return;
  }
  const id = Number(raw);
  if (!/^\d+$/.test(raw) || id > INT_MAX) {
    throw new IcebergError(
      'CORRUPT_DATA', 'Invalid manifest partition-spec-id',
    );
  }
  return id;
}

export function matchManifestPartitionSpec(
  metadata: AvroContainer['metadata'],
  table: TableMetadata,
  version: number,
  path: string,
  id: number | undefined,
  listedId?: number,
): PartitionSpec {
  if (id === undefined && version !== 1) {
    throw new IcebergError(
      'INVALID_METADATA', `Missing partition-spec-id in manifest ${path}`,
    );
  }
  const raw = metadata['partition-spec'];
  const fields = raw && parseIcebergJson(raw.toString('utf8'));
  const matches = specsFor(table).filter((spec) =>
    (id === undefined || spec['spec-id'] === id) &&
    Array.isArray(fields) &&
    fields.length === spec.fields.length &&
    spec.fields.every((field, index) => {
      const stored = object(fields[index], 'manifest partition field');
      const sources = transformSourceIds(field);
      const storedSources = stored['source-ids'] ?? [stored['source-id']];
      return (
        (stored['field-id'] ?? (version === 1
          ? legacyPartitionFieldIdStart + index
          : undefined)) ===
          field['field-id'] &&
        typeof stored.transform === 'string' &&
        partitionTransformKey(stored.transform) ===
          partitionTransformKey(field.transform) &&
        stored.name === field.name &&
        Array.isArray(storedSources) &&
        storedSources.length === sources.length &&
        sources.every((source, i) => source === storedSources[i])
      );
    }),
  );
  const listed = matches.find((spec) => spec['spec-id'] === listedId);
  if (listed) {
    return listed;
  }
  const [spec] = matches;
  if (!spec) {
    throw new IcebergError(
      'INVALID_METADATA', `Manifest ${path} uses a different partition spec`,
    );
  }
  if (matches.length !== 1) {
    throw new IcebergError(
      'INVALID_METADATA', `Ambiguous partition spec in manifest ${path}`,
    );
  }
  return spec;
}

export function partitionValue(type: AvroNode, raw: unknown): unknown {
  if (raw == null) {
    return null;
  }
  if (type.logicalType === 'uuid' && avroPrimitiveType(type) === 'uuid') {
    return formatUuid(binary(raw));
  }
  if (type.logicalType === 'decimal' && avroDecimalType(type)) {
    return formatDecimal(signedValue(binary(raw)), avroDecimalScale(type));
  }
  return raw;
}

export function manifestPartitionTypes(
  avroSchema: AvroSchema,
  spec: PartitionSpec,
): ReadonlyMap<string, Primitive> {
  const node = avroNodeResolver(avroSchema);
  const getField = (
    schema: AvroNode,
    fields: ReturnType<typeof avroRecordFieldIndex>,
    id: number,
  ): AvroNode => {
    const field = fields.get(id);
    if (!field) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Missing Avro schema for manifest field ID ${id}`,
      );
    }
    return node(field.type, schema);
  };
  const root = node(avroSchema);
  const file = getField(
    root, avroRecordFieldIndex(root, entryFieldIds), manifestField.dataFile,
  );
  const partition = getField(
    file, avroRecordFieldIndex(file, fileFieldIds), manifestField.partition,
  );
  const fields = avroRecordFieldIndex(partition, partitionFieldIds(spec));
  return new Map(
    spec.fields.map((field) => [
      field.name,
      avroPrimitiveType(getField(partition, fields, field['field-id'])),
    ]),
  );
}

export function historicalPartitionLayout(
  avroSchema: AvroSchema,
  metadata: AvroContainer['metadata'],
  spec: PartitionSpec,
): HistoricalPartitionLayout {
  const types = manifestPartitionTypes(avroSchema, spec);
  const schema = embeddedManifestSchema(metadata);
  return { types, ...(schema && { schema }) };
}

export function embeddedManifestSchema(
  metadata: AvroContainer['metadata'],
): Schema | undefined {
  if (metadata.schema === undefined) {
    return;
  }
  const stored = object(
    parseIcebergJson(metadata.schema.toString('utf8')),
    'manifest table schema',
  );
  const id =
    stored['schema-id'] ?? Number(metadata['schema-id']?.toString('utf8') ?? 0);
  if (stored.type !== 'struct') {
    throw new IcebergError('CORRUPT_DATA', 'Invalid manifest table schema');
  }
  const schema = { ...stored, 'schema-id': integer(id, 'manifest schema ID') };
  validateSchema(schema);
  return schema;
}
