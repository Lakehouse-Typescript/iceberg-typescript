import { nonnegative } from '../field-validation.js';
import {
  isEntryStatus,
  isFileContent,
  ManifestContent,
  manifestContentForFile,
  manifestField,
  manifestMetricFields,
} from '../wire.js';
import { manifestFileFormat } from '../../io/files/formats.js';
import { IcebergError } from '../../errors.js';
import {
  EntryStatus,
  FileContent,
  validateDeletionVectorMetadata,
  validateManifestContentFile,
} from '../model.js';
import type {
  ContentFileDescriptor,
  LoadedManifest,
  ManifestEntry,
  NormalizedManifestEntry,
  ManifestFile,
} from '../model.js';
import {
  asLong,
  isArray,
  integer,
  object,
  parseIcebergJson,
  string,
  stringifyIcebergJson,
  validateSchema,
} from '../../metadata/index.js';
import type { ReadLimits } from '../../io/read/limits.js';
import type {
  Field,
  IcebergType,
  PartitionSpec,
  Primitive,
  Schema,
} from '../../metadata/index.js';
import {
  parseParquetFooter,
  parquetFooterLength,
} from '../../parquet/read/file/footer.js';
import { storedParquetType } from '../../parquet/read/file/layout.js';
import { parquetSchema } from '../../parquet/schema.js';
import { encodeParquetMetadata } from '../../parquet/write/index.js';
import { decodeParquet } from '../../parquet/index.js';
import { wireSchema } from '../../metadata/schema/wire-schema.js';
import { binary } from '../../values/index.js';

const field = (
  id: number,
  name: string,
  type: IcebergType,
  required = false,
): Field => ({ id, name, type, required });
const struct = (fields: Field[]): IcebergType => ({ type: 'struct', fields });
const list = (id: number, element: Primitive): IcebergType => ({
  type: 'list',
  'element-id': id,
  element,
  'element-required': true,
});

function manifestFooter(bytes: Uint8Array) {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const length = parquetFooterLength(buffer, buffer.length);
  const { metadata } = parseParquetFooter(
    buffer.subarray(buffer.length - 8 - length, -8),
  );
  const properties = new Map(
    metadata.key_value_metadata?.map(({ key, value }) => [key, value]),
  );
  if (properties.get('format-version') !== '4') {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Expected Java v4 preview Parquet manifest header',
    );
  }
  const rawSchema = properties.get('schema');
  const schema =
    rawSchema === undefined ? undefined : parseIcebergJson(rawSchema);
  if (schema !== undefined) {
    validateSchema(schema);
  }
  return { metadata, properties, schema };
}

export function readJavaPreviewParquetManifestSchema(
  bytes: Uint8Array,
): Schema | undefined {
  return manifestFooter(bytes).schema;
}

function nullable<T>(value: unknown, read: (value: unknown) => T): T | null {
  return value == null ? null : read(value);
}

function sequence(
  value: unknown,
  label: string,
  inherited: bigint | null,
): bigint | null {
  return value == null ? inherited : nonnegative(value, label);
}

function fileFormat(value: unknown): ContentFileDescriptor['format'] {
  return manifestFileFormat(string(value, 'file format'));
}

function readList<T>(value: unknown, read: (value: unknown) => T): T[] | null {
  if (value == null) {
    return null;
  }
  if (!isArray(value)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Java v4 manifest list value',
    );
  }
  return value.map(read);
}

function readMetrics<T>(
  value: unknown,
  read: (value: unknown) => T,
): Map<number, T> | null {
  if (value == null) {
    return null;
  }
  if (!(value instanceof Map)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Java v4 manifest metrics');
  }
  const entries: Iterable<readonly [unknown, unknown], unknown, unknown> =
    value;
  return new Map(
    Array.from(entries, ([key, raw]) => [
      integer(key, 'metrics key'),
      read(raw),
    ]),
  );
}

function manifestProjection(partition: Field[]): Schema {
  const file = [
    field(manifestField.content, 'content', 'int', true),
    field(manifestField.filePath, 'file_path', 'string', true),
    field(manifestField.fileFormat, 'file_format', 'string', true),
    field(manifestField.recordCount, 'record_count', 'long', true),
    field(manifestField.fileSize, 'file_size_in_bytes', 'long', true),
    ...(partition.length
      ? [field(manifestField.partition, 'partition', struct(partition), true)]
      : []),
    ...manifestMetricFields.map(([, name, id, key, value, type]) =>
      field(id, name, {
        type: 'map',
        'key-id': key,
        key: 'int',
        'value-id': value,
        value: type === 'long' ? type : 'binary',
        'value-required': true,
      }),
    ),
    field(manifestField.keyMetadata, 'key_metadata', 'binary'),
    field(
      manifestField.splitOffsets, 'split_offsets',
      list(manifestField.splitOffset, 'long'),
    ),
    field(
      manifestField.equalityIds, 'equality_ids',
      list(manifestField.equalityId, 'int'),
    ),
    field(manifestField.sortOrderId, 'sort_order_id', 'int'),
    field(manifestField.firstRowId, 'first_row_id', 'long'),
    field(manifestField.referencedDataFile, 'referenced_data_file', 'string'),
    field(manifestField.contentOffset, 'content_offset', 'long'),
    field(manifestField.contentSize, 'content_size_in_bytes', 'long'),
  ];
  return {
    type: 'struct',
    'schema-id': 0,
    fields: [
      field(manifestField.status, 'status', 'int', true),
      field(manifestField.snapshotId, 'snapshot_id', 'long'),
      field(manifestField.sequenceNumber, 'sequence_number', 'long'),
      field(manifestField.fileSequenceNumber, 'file_sequence_number', 'long'),
      field(manifestField.dataFile, 'data_file', struct(file), true),
    ],
  };
}

export function encodeJavaPreviewParquetManifest(
  schema: Schema,
  spec: PartitionSpec,
  content: ManifestContent,
  entries: readonly ManifestEntry[],
  types: ReadonlyMap<string, Primitive>,
): Uint8Array {
  const partition = spec.fields.map(({ name, 'field-id': id }) => {
    const type = types.get(name);
    if (!type) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing manifest partition type for ${name}`,
      );
    }
    return field(id, name, type);
  });
  const rows = entries.map(
    ({
      status, snapshotId, dataSequenceNumber, fileSequenceNumber, file,
    }) => {
      validateDeletionVectorMetadata(file, 4);
      if (manifestContentForFile(file.content) !== content) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Manifest mixes data and delete files',
        );
      }
      return {
        status,
        snapshot_id: snapshotId,
        sequence_number: dataSequenceNumber,
        file_sequence_number: fileSequenceNumber,
        data_file: {
          content: file.content,
          file_path: file.path,
          file_format: file.format,
          ...(partition.length && { partition: file.partition }),
          record_count: file.recordCount,
          file_size_in_bytes: file.fileSize,
          ...Object.fromEntries(
            manifestMetricFields.map(([property, name]) => [
              name,
              file[property],
            ]),
          ),
          key_metadata: file.keyMetadata,
          split_offsets: file.splitOffsets,
          equality_ids: file.equalityIds,
          sort_order_id: file.sortOrderId,
          first_row_id: file.firstRowId,
          referenced_data_file: file.referencedDataFile,
          content_offset: file.contentOffset,
          content_size_in_bytes: file.contentSize,
        },
      };
    },
  );
  return encodeParquetMetadata(manifestProjection(partition), rows, [
    { key: 'schema', value: stringifyIcebergJson(wireSchema(schema, true)) },
    { key: 'partition-spec', value: stringifyIcebergJson(spec.fields) },
    { key: 'partition-spec-id', value: String(spec['spec-id']) },
    { key: 'format-version', value: '4' },
    {
      key: 'content',
      value: content === ManifestContent.Data ? 'data' : 'deletes',
    },
  ]);
}

function previewManifestLayout(
  bytes: Uint8Array,
  descriptor: ManifestFile,
  spec: PartitionSpec,
) {
  const { schema, metadata, properties } = manifestFooter(bytes);
  if (
    properties.get('partition-spec-id') !==
      String(descriptor.partitionSpecId) ||
    descriptor.partitionSpecId !== spec['spec-id']
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Java v4 manifest partition spec does not match its list',
    );
  }
  if (
    properties.get('content') !==
    (descriptor.content === ManifestContent.Data ? 'data' : 'deletes')
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Java v4 manifest content does not match its list',
    );
  }
  const tree = parquetSchema(metadata);
  const types = new Map<string, Primitive>();
  const partitionFields = spec.fields.map(({ name, 'field-id': id }) => {
    const type = storedParquetType(tree, [2, 102, id]);
    if (!type || type === 'file') {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Missing or invalid Java v4 manifest partition field ID ${id}`,
      );
    }
    types.set(name, type);
    return field(id, name, type);
  });
  return { schema, types, partitionFields };
}

/**
 * Iceberg Java 1.12 preview used v3-style entries in Parquet leaves behind an
 * Avro list.
 */
export async function readJavaPreviewParquetManifest(
  bytes: Uint8Array,
  descriptor: ManifestFile,
  spec: PartitionSpec,
  readLimits?: ReadLimits,
): Promise<LoadedManifest> {
  const { schema, types, partitionFields } = previewManifestLayout(
    bytes, descriptor, spec,
  );
  const rows = await decodeParquet(bytes, manifestProjection(partitionFields), {
    ...(readLimits && { readLimits }),
  });
  let nextRowId = descriptor.firstRowId;
  const entries = rows.map((row): NormalizedManifestEntry => {
    const { status } = row;
    if (!isEntryStatus(status)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid Java v4 manifest entry status ${status}`,
      );
    }
    const data = object(row.data_file, 'Java v4 manifest data file');
    const { content } = data;
    if (
      !isFileContent(content) ||
      manifestContentForFile(content) !== descriptor.content
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected file content ${content}`,
      );
    }
    const recordCount = nonnegative(data.record_count, 'record count');
    let firstRowId = sequence(data.first_row_id, 'file first row ID', null);
    if (content !== FileContent.Data && firstRowId !== null) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'A delete file cannot have a first row ID',
      );
    }
    if (
      content === FileContent.Data &&
      status !== EntryStatus.Deleted &&
      firstRowId === null &&
      nextRowId !== null
    ) {
      firstRowId = nextRowId;
      nextRowId = asLong(nextRowId + recordCount, 'next inherited row ID');
    }
    const file: ContentFileDescriptor = {
      content,
      recordCount,
      firstRowId,
      path: string(data.file_path, 'file path'),
      format: fileFormat(data.file_format),
      fileSize: nonnegative(data.file_size_in_bytes, 'file size'),
      partition: partitionFields.length
        ? object(data.partition, 'Java v4 partition tuple')
        : {},
      keyMetadata: nullable(data.key_metadata, binary),
      splitOffsets: readList(data.split_offsets, (value) =>
        nonnegative(value, 'split offset'),
      ),
      sortOrderId: nullable(data.sort_order_id, (value) =>
        integer(value, 'sort order ID'),
      ),
      equalityIds: readList(data.equality_ids, (value) =>
        integer(value, 'equality field ID'),
      ),
      referencedDataFile: nullable(data.referenced_data_file, (value) =>
        string(value, 'referenced data file'),
      ),
      contentOffset: nullable(data.content_offset, (value) =>
        asLong(value, 'content offset'),
      ),
      contentSize: nullable(data.content_size_in_bytes, (value) =>
        asLong(value, 'content size'),
      ),
    };
    validateManifestContentFile(file, 4);
    for (const [property, name, , , , type] of manifestMetricFields) {
      if (type === 'long') {
        file[property] = readMetrics(data[name], (value) =>
          nonnegative(value, property),
        );
      } else {
        file[property] = readMetrics(data[name], binary);
      }
    }
    const inherited =
      descriptor.sequenceNumber === 0n || status === EntryStatus.Added
        ? descriptor.sequenceNumber
        : null;
    return {
      status,
      file,
      snapshotId:
        row.snapshot_id == null
          ? descriptor.snapshotId
          : asLong(row.snapshot_id, 'snapshot ID'),
      dataSequenceNumber: sequence(
        row.sequence_number,
        'data sequence number',
        inherited,
      ),
      fileSequenceNumber: sequence(
        row.file_sequence_number,
        'file sequence number',
        inherited,
      ),
    };
  });
  return { entries, historicalLayout: { types, ...(schema && { schema }) } };
}
