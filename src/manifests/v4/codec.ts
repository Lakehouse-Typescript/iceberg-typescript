import { plainMagic } from '../../parquet/format.js';
import { manifestField } from '../wire.js';
import { IcebergError } from '../../errors.js';
import type { Field, Schema } from '../../metadata/index.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { overlayColumnRows } from '../../rows/column-file-overlay.js';
import {
  parquetFooterLength,
  parseParquetFooter,
} from '../../parquet/read/file/footer.js';
import { storedParquetType } from '../../parquet/read/file/layout.js';
import { parquetChildById, parquetSchema } from '../../parquet/schema.js';
import { encodeParquetMetadata } from '../../parquet/write/index.js';
import { decodeParquetRows } from '../../parquet/index.js';
import { allowsPrimitivePromotion } from '../../values/index.js';
import {
  manifestCount,
  readTrackedFile,
  validateSplitOffsets,
  validateTrackedFile,
} from './entry.js';
import {
  V4_CONTENT_STATS_ID,
  v4Field,
  v4StatsReadLayout,
  v4StatsWriteLayout,
  v4Struct,
  writeV4ContentStats,
} from './stats-schema.js';
import type {
  V4ColumnFile,
  V4Manifest,
  V4ManifestInfo,
  V4ManifestWriteOptions,
  V4TrackedFile,
} from './types.js';

export type {
  V4ColumnFile,
  V4DeletionVector,
  V4FieldStats,
  V4Manifest,
  V4ManifestInfo,
  V4ManifestWriteOptions,
  V4TrackedFile,
  V4Tracking,
} from './types.js';

const trackingType = v4Struct([
  v4Field(manifestField.status, 'status', 'int', true),
  v4Field(manifestField.snapshotId, 'snapshot_id', 'long'),
  v4Field(manifestField.sequenceNumber, 'sequence_number', 'long'),
  v4Field(manifestField.fileSequenceNumber, 'file_sequence_number', 'long'),
  v4Field(5, 'modified_snapshot_id', 'long'),
  v4Field(manifestField.firstRowId, 'first_row_id', 'long'),
  v4Field(6, 'deleted_positions', 'binary'),
  v4Field(7, 'replaced_positions', 'binary'),
  v4Field(8, 'snapshot_timestamp', 'timestamptz'),
]);
const manifestInfoType = v4Struct([
  v4Field(521, 'format_version', 'int', true),
  v4Field(522, 'dv', 'binary'),
  v4Field(504, 'added_files_count', 'int', true),
  v4Field(505, 'existing_files_count', 'int', true),
  v4Field(525, 'modified_files_count', 'int', true),
  v4Field(506, 'deleted_files_count', 'int', true),
  v4Field(523, 'replaced_files_count', 'int', true),
  v4Field(512, 'added_rows_count', 'long', true),
  v4Field(513, 'existing_rows_count', 'long', true),
  v4Field(526, 'modified_rows_count', 'long', true),
  v4Field(514, 'deleted_rows_count', 'long', true),
  v4Field(524, 'replaced_rows_count', 'long', true),
  v4Field(516, 'min_sequence_number', 'long', true),
]);
const dvType = v4Struct([
  v4Field(155, 'location', 'string', true),
  v4Field(manifestField.contentOffset, 'offset', 'long', true),
  v4Field(manifestField.contentSize, 'size_in_bytes', 'long', true),
  v4Field(156, 'cardinality', 'long', true),
  v4Field(149, 'key_metadata', 'binary'),
]);
const columnFileType = v4Struct([
  v4Field(160, 'location', 'string', true),
  v4Field(
    161,
    'field_ids',
    {
      type: 'list',
      'element-id': 162,
      element: 'int',
      'element-required': true,
    },
    true,
  ),
  v4Field(163, 'file_format', 'string', true),
  v4Field(164, 'file_size_in_bytes', 'long', true),
  v4Field(165, 'key_metadata', 'binary'),
]);
const fixedFields = [
  v4Field(manifestField.content, 'content_type', 'int', true),
  v4Field(147, 'tracking', trackingType, true),
  v4Field(manifestField.filePath, 'location', 'string', true),
  v4Field(manifestField.fileFormat, 'file_format', 'string', true),
  v4Field(manifestField.fileSize, 'file_size_in_bytes', 'long', true),
  v4Field(manifestField.recordCount, 'record_count', 'long', true),
  v4Field(manifestField.keyMetadata, 'key_metadata', 'binary'),
  v4Field(manifestField.splitOffsets, 'split_offsets', {
    type: 'list',
    'element-id': manifestField.splitOffset,
    element: 'long',
    'element-required': true,
  }),
  v4Field(141, 'spec_id', 'int'),
  v4Field(manifestField.sortOrderId, 'sort_order_id', 'int'),
  v4Field(151, 'tight_stats', 'boolean'),
  v4Field(150, 'manifest_info', manifestInfoType),
  v4Field(148, 'deletion_vector', dvType),
  v4Field(158, 'column_files', {
    type: 'list',
    'element-id': 159,
    element: columnFileType,
    'element-required': true,
  }),
];

function manifestSchema(
  schemaId: number,
  partitions: Field[],
  stats: Field[],
): Schema {
  return {
    type: 'struct',
    'schema-id': schemaId,
    fields: [
      ...fixedFields,
      ...(partitions.length
        ? [v4Field(manifestField.partition, 'partition', v4Struct(partitions))]
        : []),
      ...(stats.length
        ? [v4Field(V4_CONTENT_STATS_ID, 'content_stats', v4Struct(stats))]
        : []),
    ],
  };
}

interface LeafColumns {
  files: readonly V4ColumnFile[];
  recordCount: bigint;
  partitionFields: readonly Field[];
  statsLayout: ReadonlyMap<number, Field>;
  open(
    schema: Schema,
    column: V4ColumnFile,
  ): AsyncGenerator<Record<string, unknown>, void, unknown>;
}

function readManifestFooter(bytes: Uint8Array) {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (!buffer.subarray(0, 4).equals(plainMagic)) {
    throw new IcebergError('CORRUPT_DATA', 'Expected a v4 Parquet manifest');
  }
  const length = parquetFooterLength(buffer, buffer.length);
  const { metadata } = parseParquetFooter(
    buffer.subarray(buffer.length - length - 8, -8),
  );
  const tags = new Map<string, string | undefined>();
  for (const { key, value } of metadata.key_value_metadata ?? []) {
    if (key !== 'schema-id' && key !== 'format-version') {
      continue;
    }
    if (tags.has(key)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Duplicate v4 Parquet manifest property ${key}`,
      );
    }
    tags.set(key, value);
  }
  if (tags.get('format-version') !== '4') {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Expected v4 Parquet manifest format-version 4',
    );
  }
  const rawSchemaId = tags.get('schema-id');
  if (rawSchemaId === undefined || !/^\d+$/.test(rawSchemaId)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing or invalid v4 manifest schema-id',
    );
  }
  const schemaId = manifestCount(Number(rawSchemaId), 'v4 manifest schema ID');
  return { metadata, schemaId };
}

export async function decodeV4Manifest(
  bytes: Uint8Array,
  columns?: LeafColumns,
  readLimits?: ReadLimits,
  statsFields?: ReadonlySet<number>,
): Promise<V4Manifest> {
  const { metadata, schemaId } = readManifestFooter(bytes);
  const tree = parquetSchema(metadata);
  const partition = parquetChildById(tree, 102);
  const physicalPartitions = (partition?.children ?? []).map((child) => {
    const id = child.element.field_id;
    if (id === undefined || id <= 0 || !partition) {
      throw new IcebergError('CORRUPT_DATA', 'Missing v4 partition field ID');
    }
    const type = storedParquetType(partition, [id]);
    if (!type || type === 'unknown') {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid v4 partition type for field ID ${id}`,
      );
    }
    return v4Field(id, child.element.name, type);
  });
  const stats = v4StatsReadLayout(tree, statsFields);
  const partitions = new Map(
    physicalPartitions.map((field) => [field.id, field]),
  );
  for (const field of columns?.partitionFields ?? []) {
    const before = partitions.get(field.id);
    if (
      !before ||
      (typeof before.type === 'string' &&
        typeof field.type === 'string' &&
        allowsPrimitivePromotion(before.type, field.type, 4))
    ) {
      partitions.set(field.id, field);
    }
  }
  for (const [id, field] of columns?.statsLayout ?? []) {
    if (statsFields && !statsFields.has(id)) {
      continue;
    }
    const before = stats.get(id);
    if (!before) {
      stats.set(id, { ...field, name: `stats_${field.id}` });
    } else if (
      typeof before.type !== 'string' &&
      before.type.type === 'struct' &&
      typeof field.type !== 'string' &&
      field.type.type === 'struct'
    ) {
      const present = new Set(before.type.fields.map((child) => child.id));
      stats.set(id, {
        ...before,
        type: v4Struct([
          ...before.type.fields,
          ...field.type.fields.filter((child) => !present.has(child.id)),
        ]),
      });
    }
  }
  const partitionFields = columns
    ? partitionColumns([...partitions.values()])
    : physicalPartitions;
  const schema = manifestSchema(schemaId, partitionFields, [...stats.values()]);
  const options = readLimits && { readLimits };
  const raw = columns
    ? overlayColumnRows(
        schema,
        columns.files,
        columns.recordCount,
        (projection, column) =>
          column
            ? columns.open(projection, column)
            : decodeParquetRows(bytes, projection, options),
      )
    : decodeParquetRows(bytes, schema, options);
  const files: V4TrackedFile[] = [];
  for await (const row of raw) {
    files.push(readTrackedFile(row, partitionFields, stats));
  }
  return {
    schemaId,
    partitionFields,
    files,
    ...(stats.size > 0 && { contentStatsLayout: stats }),
  };
}

function writeManifestInfo(info: V4ManifestInfo): Record<string, unknown> {
  return {
    format_version: info.formatVersion,
    dv: info.dv,
    added_files_count: info.addedFilesCount,
    existing_files_count: info.existingFilesCount,
    modified_files_count: info.modifiedFilesCount,
    deleted_files_count: info.deletedFilesCount,
    replaced_files_count: info.replacedFilesCount,
    added_rows_count: info.addedRowsCount,
    existing_rows_count: info.existingRowsCount,
    modified_rows_count: info.modifiedRowsCount,
    deleted_rows_count: info.deletedRowsCount,
    replaced_rows_count: info.replacedRowsCount,
    min_sequence_number: info.minSequenceNumber,
  };
}

function partitionColumns(fields: readonly Field[]): Field[] {
  const ids = new Set<number>();
  const names = new Set<string>();
  return fields.map((field) => {
    const { id, type } = field;
    if (
      id <= 0 ||
      ids.has(id) ||
      typeof type !== 'string' ||
      type === 'unknown'
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid v4 partition field ID or type ${id}`,
      );
    }
    ids.add(id);
    let name = field.name;
    while (names.has(name)) {
      name += `_${id}`;
    }
    names.add(name);
    return v4Field(id, name, type);
  });
}

function overlapsPartitionIds(
  field: Field, partitionIds: ReadonlySet<number>,
): boolean {
  const { id, type } = field;
  return partitionIds.has(id) ||
    (typeof type !== 'string' && type.type === 'struct' &&
      type.fields.some((child) => overlapsPartitionIds(child, partitionIds)));
}

export function encodeV4Manifest(
  files: readonly V4TrackedFile[],
  options: V4ManifestWriteOptions,
): Uint8Array {
  const schemaId = manifestCount(options.schemaId, 'v4 manifest schema ID');
  const partitions = partitionColumns(options.partitionFields ?? []);
  const partitionNames = new Map(partitions.map(({ id, name }) => [id, name]));
  const layout =
    options.contentStatsLayout ??
    v4StatsWriteLayout(options.contentStatsFields ?? []);
  let filtered: Map<number, Field> | undefined;
  let omittedStats: Set<number> | undefined;
  if (partitions.length) {
    const partitionIds = new Set(partitionNames.keys());
    for (const [id, field] of layout) {
      if (overlapsPartitionIds(field, partitionIds)) {
        (filtered ??= new Map(layout)).delete(id);
        (omittedStats ??= new Set()).add(id);
      }
    }
  }
  const stats = filtered ?? layout;
  const rows = files.map((file) => {
    validateTrackedFile(file);
    if (file.splitOffsets) {
      validateSplitOffsets(file.splitOffsets, 'INVALID_ARGUMENT');
    }
    const { tracking, manifestInfo, deletionVector: dv } = file;
    const partition = file.partition?.size
      ? Object.fromEntries(
          Array.from(file.partition, ([id, value]) => {
            const name = partitionNames.get(id);
            if (name === undefined) {
              throw new IcebergError(
                'INVALID_ARGUMENT',
                `Missing v4 partition schema for field ID ${id}`,
              );
            }
            return [name, value];
          }),
        )
      : null;
    const contentStats = writeV4ContentStats(
      file.contentStats, stats, omittedStats,
    );
    return {
      content_type: file.contentType,
      tracking: {
        status: tracking.status,
        snapshot_id: tracking.snapshotId,
        sequence_number: tracking.dataSequenceNumber,
        file_sequence_number: tracking.fileSequenceNumber,
        modified_snapshot_id: tracking.modifiedSnapshotId,
        first_row_id: tracking.firstRowId,
        deleted_positions: tracking.deletedPositions,
        replaced_positions: tracking.replacedPositions,
        snapshot_timestamp: tracking.snapshotTimestamp,
      },
      location: file.location,
      file_format: file.fileFormat.toLowerCase(),
      file_size_in_bytes: file.fileSize,
      record_count: file.recordCount,
      key_metadata: file.keyMetadata,
      split_offsets: file.splitOffsets,
      spec_id: file.specId,
      sort_order_id: file.sortOrderId,
      tight_stats: file.tightStats,
      ...(partitions.length ? { partition } : {}),
      ...(stats.size ? { content_stats: contentStats } : {}),
      manifest_info: manifestInfo && writeManifestInfo(manifestInfo),
      deletion_vector: dv && {
        location: dv.location,
        offset: dv.offset,
        size_in_bytes: dv.sizeInBytes,
        cardinality: dv.cardinality,
        key_metadata: dv.keyMetadata,
      },
      column_files: file.columnFiles?.map((column) => ({
        location: column.location,
        field_ids: column.fieldIds,
        file_format: column.fileFormat.toLowerCase(),
        file_size_in_bytes: column.fileSize,
        key_metadata: column.keyMetadata,
      })),
    };
  });
  return encodeParquetMetadata(
    manifestSchema(schemaId, partitions, [...stats.values()]),
    rows,
    [
      { key: 'schema-id', value: String(schemaId) },
      { key: 'format-version', value: '4' },
    ],
    options.properties,
  );
}
