import { requiredValue } from '../../required-value.js';
import { validateSchemaVersion, validateWriteTypes } from './field-values.js';
import { cloneSchema, schemaFor } from './schema.js';
import { fieldPath } from './fields.js';
import {
  externalTableLocation, relativizeMetadataPath,
} from '../location.js';
import {
  buildInitialMetadata, type CreateMetadataOptions,
} from '../initial-metadata.js';
import {
  javaV4PreviewManifestLayout,
  legacySortOrders,
  singleTransformSource,
  specsFor,
  v4ManifestLayoutProperty,
  requiresJavaCompatibleTruncate,
  validatePartitionNames,
  validatePartitionWrite,
  validateSortOrderWrite,
} from '../partitioning/layout.js';
import { serializeTableMetadata } from '../table-metadata.js';
import type {
  DeepReadonly, PartitionSpec, Schema, Snapshot, SortOrder, TableMetadata,
} from '../types.js';
import { wireSchema } from './wire-schema.js';
import { IcebergError } from '../../errors.js';
import {
  isStatisticsPath,
  tableStatisticsEntries,
} from '../metrics/statistics.js';
import { INT_MAX, mainBranch } from './values.js';
import { transformType } from '../../values/partition.js';
import { defaultPartitionSpec, validateSpec } from '../../partition/spec.js';
import { legacyPartitionFieldIdStart } from '../../partition/field-ids.js';
import { rowOrdering } from '../../write/sort.js';

export {
  schemaDefinition,
  schemaTypeDefinition,
  validateNewSchemaDefaults,
  wireDefault,
  wireSchema,
  wireType,
} from './wire-schema.js';

export function wireMetadata(
  metadata: TableMetadata,
  legacyDefaults = true,
): Omit<TableMetadata, 'location'> & { location?: string } {
  const head = metadata['current-snapshot-id'];
  const draftV4 =
    metadata['format-version'] === 4 &&
    metadata.properties?.[v4ManifestLayoutProperty] !==
      javaV4PreviewManifestLayout;
  const paths = draftV4 ? wireV4MetadataPaths(metadata) : undefined;
  const v1 = metadata['format-version'] === 1;
  const schema = v1 ? schemaFor(metadata) : metadata.schema;
  const spec = v1 && specsFor(metadata).find((item) =>
    item['spec-id'] === (metadata['default-spec-id'] ?? 0),
  );
  if (spec === undefined) {
    throw new IcebergError(
      'INVALID_METADATA', 'Missing default partition spec',
    );
  }
  const wire = {
    ...metadata,
    ...paths,
    ...(v1 && legacySortOrders(metadata)),
    ...(metadata['format-version'] >= 3 &&
      (head == null || head === -1n) && { 'current-snapshot-id': null }),
    ...(schema
      ? { schema: wireSchema(schema, legacyDefaults) }
      : {}),
    ...(spec && { 'partition-spec': spec.fields }),
    ...(metadata.schemas
      ? {
          schemas: metadata.schemas.map((schema) =>
            wireSchema(schema, legacyDefaults),
          ),
        }
      : {}),
  };
  if (v1) {
    delete wire['last-sequence-number'];
    if (wire.snapshots?.some((snapshot) =>
      snapshot['sequence-number'] !== undefined)) {
      wire.snapshots = wire.snapshots.map(({
        'sequence-number': _sequence, ...snapshot
      }) => snapshot);
    }
  }
  // Keep named refs and retention rules stored by older Java writers.
  if (v1 && wire.refs && Object.entries(wire.refs).every(([name, ref]) =>
    name === mainBranch && ref['min-snapshots-to-keep'] === undefined &&
    ref['max-snapshot-age-ms'] === undefined &&
    ref['max-ref-age-ms'] === undefined,
  )) {
    delete wire.refs;
  }
  if (metadata[externalTableLocation] === metadata.location) {
    const { location: _location, ...external } = wire;
    return external;
  }
  return wire;
}

function wireV4MetadataPaths(metadata: TableMetadata): Partial<TableMetadata> {
  const relative = (path: string) =>
    relativizeMetadataPath(metadata.location, path);
  return {
    ...(metadata.snapshots && {
      snapshots: metadata.snapshots.map((snapshot) =>
        wireSnapshot(snapshot, metadata.location),
      ),
    }),
    ...(metadata['metadata-log'] && {
      'metadata-log': metadata['metadata-log'].map((entry) => ({
        ...entry,
        'metadata-file': relative(entry['metadata-file']),
      })),
    }),
    ...(Array.isArray(metadata.statistics) && {
      statistics: tableStatisticsEntries(metadata).map((entry) =>
        isStatisticsPath(entry) ? {
          ...entry,
          'statistics-path': relative(entry['statistics-path']),
        } : entry,
      ),
    }),
    ...(metadata['partition-statistics'] && {
      'partition-statistics': metadata['partition-statistics'].map((entry) => ({
        ...entry,
        'statistics-path': relative(entry['statistics-path']),
      })),
    }),
  };
}

export function wireSnapshot(
  snapshot: Snapshot,
  tableLocation: string,
): Snapshot {
  return snapshot['root-manifest'] === undefined
    ? snapshot
    : {
        ...snapshot,
        'root-manifest': relativizeMetadataPath(
          tableLocation,
          snapshot['root-manifest'],
        ),
      };
}

export function createMetadata(
  location: string,
  inputSchema: Schema | DeepReadonly<Schema>,
  options: CreateMetadataOptions = {},
): TableMetadata {
  return prepareInitialMetadata(location, inputSchema, options).state;
}

export function prepareInitialMetadata(
  location: string,
  inputSchema: Schema | DeepReadonly<Schema>,
  options: CreateMetadataOptions,
  indent?: number,
  legacyDefaults = false,
) {
  const schema = cloneSchema(inputSchema);
  const { metadata, fields } = buildInitialMetadata(
    location,
    schema,
    options,
  );
  validateWriteTypes(schema, metadata['format-version'], fields.values());
  const validate = () => validateSchemaVersion(
    schema,
    metadata['format-version'],
    fields.values(),
  );
  if (!legacyDefaults) {
    validate();
  }
  const prepared = serializeTableMetadata(
    wireMetadata(metadata, legacyDefaults), indent,
  );
  if (legacyDefaults) {
    validate();
  }
  const { state } = prepared;
  const version = state['format-version'];
  if (version === 1 || version === 2) {
    validateLegacyTableLayout(
      schema, version, specsFor(state)[0], state['sort-orders']?.[0],
      requiresJavaCompatibleTruncate(state),
    );
  } else {
    validateSpec(
      schema, defaultPartitionSpec(state), version, false,
      options.transformResolver, requiresJavaCompatibleTruncate(state),
    );
    const order = requiredValue(
      requiredValue(
      state['sort-orders'],
      'Iceberg sort-order metadata list',
      )[0],
      'default Iceberg sort order',
    );
    validateSortOrderWrite(schema, order, version);
    rowOrdering(schema, order, options.transformResolver);
  }
  return prepared;
}

export function validateLegacyTableLayout(
  schema: Schema,
  version: 1 | 2,
  spec: PartitionSpec = { 'spec-id': 0, fields: [] },
  order: SortOrder = { 'order-id': 0, fields: [] },
  javaCompatible = false,
): void {
  const specId = spec['spec-id'];
  if (!Number.isInteger(specId) || specId < 0 || specId > INT_MAX) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid partition spec ID');
  }
  validatePartitionNames(schema, [spec]);
  for (const [index, field] of spec.fields.entries()) {
    const id = field['field-id'];
    if (!Number.isInteger(id) || id < legacyPartitionFieldIdStart ||
      id > INT_MAX || (version === 1 &&
        id !== legacyPartitionFieldIdStart + index)) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Invalid partition field ${field.name} (ID ${id})`,
      );
    }
    const sourceId = singleTransformSource(field);
    if (field.transform === 'void') {
      continue;
    }
    const source = fieldPath(schema.fields, sourceId)?.at(-1);
    if (!source) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Invalid partition source ID ${sourceId}`,
      );
    }
    transformType(field.transform, source.type);
  }
  validatePartitionWrite(schema, spec, version, undefined, javaCompatible);
  const orderId = order['order-id'];
  if (!Number.isInteger(orderId) || orderId < 0 || orderId > INT_MAX ||
    (orderId === 0) !== (order.fields.length === 0)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Iceberg sort order');
  }
  for (const field of order.fields) {
    const id = singleTransformSource(field);
    const type = fieldPath(schema.fields, id)?.at(-1)?.type;
    if (typeof type !== 'string') {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Invalid sort field for source ID ${id}`,
      );
    }
    transformType(field.transform, type);
  }
  validateSortOrderWrite(schema, order, version);
}
