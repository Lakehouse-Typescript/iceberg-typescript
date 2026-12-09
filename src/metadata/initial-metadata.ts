import { randomUuid } from '../runtime/random.js';
import { planConstraintEdits } from './schema/constraints.js';
import type { ConstraintEdit, ConstraintInput } from './schema/constraints.js';
import { legacyAbsoluteMetadataPath, qualifiedMetadataPath }
  from './location.js';
import { IcebergError } from '../errors.js';
import { initialLastAssignedPartitionFieldId } from '../partition/field-ids.js';
import { transformSourceIds } from './partitioning/layout.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import {
  appendStatsOnlyFields,
  type StatsOnlyFieldInput,
} from './metrics/fields.js';
import { cloneSchema, indexSchema } from './schema/schema.js';
import {
  defaultFormatVersion, formatVersionProperty, metadataTimestamp,
  tableCreationVersion,
} from './schema/values.js';
import type {
  DeepReadonly, Field, FormatVersion, LongLike, PartitionSpec, Schema,
  SortOrder,
  TableMetadata,
} from './types.js';

export interface TableDefinitionOptions {
  formatVersion?: FormatVersion | undefined;
  partitionSpec?: PartitionSpec;
  sortOrder?: SortOrder;
  properties?: Record<string, string> | undefined;
  transformResolver?: TransformResolver;
}

export interface CreateMetadataOptions extends TableDefinitionOptions {
  constraints?: readonly ConstraintInput[] | undefined;
  statsFields?: readonly StatsOnlyFieldInput[];
  now?: LongLike;
}

export function buildInitialMetadata(
  location: string,
  inputSchema: Schema | DeepReadonly<Schema>,
  options: CreateMetadataOptions,
): { metadata: TableMetadata; fields: ReadonlyMap<number, Field> } {
  const { [formatVersionProperty]: requestedVersion, ...properties } =
    options.properties ?? {};
  const version = tableCreationVersion(options.formatVersion, requestedVersion)
    ?? defaultFormatVersion;
  const schema = cloneSchema(inputSchema);
  const fields = indexSchema(schema);
  const partitionSpec = options.partitionSpec;
  const spec =
    partitionSpec == null
      ? { 'spec-id': 0, fields: [] }
      : structuredClone(partitionSpec);
  const sortOrder = options.sortOrder;
  const order =
    sortOrder == null
      ? { 'order-id': 0, fields: [] }
      : structuredClone(sortOrder);
  let lastColumnId = 0;
  for (const id of fields.keys()) {
    lastColumnId = Math.max(lastColumnId, id);
  }
  let lastPartitionId = initialLastAssignedPartitionFieldId;
  for (const field of spec.fields) {
    for (const id of transformSourceIds(field)) {
      if (!fields.has(id)) {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Invalid partition source ID ${id}`,
        );
      }
    }
    lastPartitionId = Math.max(lastPartitionId, field['field-id']);
  }
  let tableLocation = location;
  if (version === 2) {
    tableLocation = qualifiedMetadataPath(location);
  } else if (version === 4) {
    tableLocation = legacyAbsoluteMetadataPath(location);
  }
  const metadata: TableMetadata = {
    'format-version': version,
    'table-uuid': randomUuid(),
    location: tableLocation,
    'last-updated-ms': metadataTimestamp(
      options.now ?? Date.now(), 'last-updated-ms',
    ),
    'last-column-id': lastColumnId,
    schemas: [schema],
    'current-schema-id': schema['schema-id'],
    'partition-specs': [spec],
    'default-spec-id': spec['spec-id'],
    'last-partition-id': lastPartitionId,
    'sort-orders': [order],
    'default-sort-order-id': order['order-id'],
    'current-snapshot-id': version >= 3 ? null : -1n,
    properties,
    snapshots: [],
    'snapshot-log': [],
    'metadata-log': [],
  };
  if (version === 1) {
    metadata.schema = schema;
    metadata['partition-spec'] = spec.fields;
  } else {
    metadata['last-sequence-number'] = 0n;
    metadata.refs = {};
  }
  if (version >= 3) {
    metadata['next-row-id'] = 0n;
  }
  const withStats = options.statsFields
    ? appendStatsOnlyFields(metadata, options.statsFields)
    : metadata;
  if (options.constraints !== undefined) {
    const edits = options.constraints.map((constraint): ConstraintEdit => ({
      action: 'add',
      constraint,
    }));
    return {
      metadata:
        planConstraintEdits(withStats, edits, metadata['last-updated-ms']) ??
        withStats,
      fields,
    };
  }
  return { metadata: withStats, fields };
}
