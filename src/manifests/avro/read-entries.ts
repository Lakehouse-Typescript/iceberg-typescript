import {
  isFileContent,
  manifestContentForFile,
  manifestField,
  ManifestContent,
} from '../wire.js';
import { manifestFileFormat } from '../../io/files/formats.js';
import { IcebergError } from '../../errors.js';
import type { ReadLimits } from '../../io/read/limits.js';
import type { IntegerRange } from '../../predicate/expression/types.js';
import { decodeInternalAvro } from '../../avro/container/index.js';
import {
  asLong, integer, nullableInt, nullableLong, object, string,
} from '../../metadata/schema/values.js';
import { schemaFor } from '../../metadata/schema/schema.js';
import type { Schema, PartitionSpec, TableMetadata }
  from '../../metadata/index.js';
import { isKnownTransform } from '../../values/index.js';
import type { AvroContainer, AvroNode } from '../../avro/index.js';
import {
  avroFieldReader,
  avroRecordFieldIndex,
} from '../../avro/records/schema.js';
import { v4VectorDataLocations } from '../v4/types.js';
import { legacyAbsoluteMetadataPath } from '../../metadata/location.js';
import type {
  ManifestFile,
  LoadedManifest,
  ManifestReadDescriptor,
  NormalizedManifestEntry,
  Partition,
  ContentFileDescriptor,
  ContentFile,
} from '../model.js';
import {
  avroManifestSpecId,
  embeddedManifestSchema,
  historicalPartitionLayout,
  manifestSchemaResolver,
  matchManifestPartitionSpec,
  partitionValue,
} from './partition-layout.js';
import { hasPartitionSources } from '../partition-layout.js';
import {
  entryFieldIds, fileFieldIds, manifestFileFieldRemap, partitionFieldIds,
} from './field-ids.js';
import { filterManifestBounds } from './manifest-bounds.js';
import {
  absentFileMetrics,
  omitFileMetrics,
  selectedFileMetrics,
  readFileMetrics,
} from './file-metrics.js';
import {
  nonnegative,
  optionalNonnegativeLong,
  nullableArray,
  bytesOrNull,
  manifestEntryStatus,
  validateEntrySequenceOrder,
} from '../field-validation.js';
import {
  FileContent,
  EntryStatus,
  legacyFileSequence,
  validateManifestContentFile,
} from '../model.js';

export function manifestPartitionSpecId(
  input: Uint8Array,
  path: string,
  table?: TableMetadata,
  inline = false,
): number {
  const { metadata, schema } = decodeInternalAvro(input);
  const version = Number(metadata['format-version']?.toString('utf8') ?? '1');
  if (inline) {
    const fields = avroRecordFieldIndex(schema, entryFieldIds);
    if (
      version !== 1 || fields.has(manifestField.sequenceNumber) ||
      fields.has(manifestField.fileSequenceNumber)
    ) {
      throw new IcebergError(
        'CORRUPT_DATA', `An inline snapshot requires a v1 manifest: ${path}`,
      );
    }
  }
  const id = avroManifestSpecId(metadata);
  if (id !== undefined) {
    return id;
  }
  if (!table) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Table metadata is required to resolve the partition spec in ${path}`,
    );
  }
  return matchManifestPartitionSpec(
    metadata, table, version, path, undefined,
  )['spec-id'];
}

export function readAvroManifestSchema(input: Uint8Array): Schema | undefined {
  return embeddedManifestSchema(decodeInternalAvro(input).metadata);
}

export function decodeAvroManifest(
  bytes: Uint8Array,
  descriptor: ManifestReadDescriptor,
  spec: PartitionSpec,
  rewriteTable?: TableMetadata,
  includeEmbeddedSchema = false,
  readLimits?: ReadLimits,
): LoadedManifest {
  const container = decodeInternalAvro(bytes, undefined, readLimits);
  const entries = Array.from(manifestEntries(container, descriptor, spec));
  const embedded = includeEmbeddedSchema
    ? embeddedManifestSchema(container.metadata)
    : undefined;
  const loaded = { entries, ...(embedded && { embeddedSchema: embedded }) };
  // Retained schemas can predate a partition promotion once the source has been
  // dropped.
  if (
    spec.fields.every((field) => isKnownTransform(field.transform)) &&
    (!rewriteTable || hasPartitionSources(schemaFor(rewriteTable), spec))
  ) {
    return loaded;
  }
  const { schema, metadata } = container;
  return {
    ...loaded,
    get historicalLayout() {
      return historicalPartitionLayout(schema, metadata, spec);
    },
  };
}

type ManifestDescriptor = Omit<ManifestFile, 'snapshotId'> & {
  snapshotId: bigint | null;
};

interface ManifestRowIds {
  next: bigint | null;
}

function inheritRowId(ids: ManifestRowIds, records: bigint): bigint | null {
  const first = ids.next;
  if (first !== null) {
    ids.next = asLong(first + records, 'next inherited row ID');
  }
  return first;
}

export function* readManifest(
  input: Uint8Array,
  descriptor: ManifestDescriptor,
  spec: PartitionSpec,
  readLimits?: ReadLimits,
): IterableIterator<NormalizedManifestEntry, void, unknown> {
  yield* manifestEntries(
    decodeInternalAvro(input, selectedFileMetrics, readLimits),
    descriptor,
    spec,
    'projected',
  );
}

export function readManifestWithoutMetrics(
  input: Uint8Array,
  descriptor: ManifestDescriptor,
  spec: PartitionSpec,
  readLimits?: ReadLimits,
): IterableIterator<NormalizedManifestEntry, void, unknown> {
  return manifestEntries(
    decodeInternalAvro(input, omitFileMetrics, readLimits),
    descriptor,
    spec,
    false,
  );
}

export function readManifestWithSelectedMetrics(
  input: Uint8Array,
  descriptor: ManifestDescriptor,
  spec: PartitionSpec,
  fields: ReadonlySet<number>,
  readLimits?: ReadLimits,
  fileRange?: IntegerRange,
  onSkipped?: () => void,
  compactEmptyStats?: true,
): IterableIterator<NormalizedManifestEntry, void, unknown> {
  const probe = fileRange && spec.fields.length === 0 &&
    !descriptor.legacyAbsolutePaths &&
    descriptor.content === ManifestContent.Data;
  const rowIds = { next: descriptor.firstRowId };
  const inherit = rowIds.next === null ? undefined : (rows: bigint) => {
    inheritRowId(rowIds, rows);
  };
  return manifestEntries(
    decodeInternalAvro(
      input,
      (header) => {
        const reader = selectedFileMetrics(header, fields);
        return probe
          ? filterManifestBounds(header, reader, fileRange, onSkipped, inherit)
          : reader;
      },
      readLimits,
    ),
    descriptor,
    spec,
    compactEmptyStats ? 'compact-projected' : 'projected',
    fields,
    rowIds,
  );
}

export function* manifestEntries(
  container: AvroContainer,
  descriptor: ManifestDescriptor,
  spec: PartitionSpec,
  includeMetrics: boolean | 'projected' | 'compact-projected' = true,
  selectedMetrics?: ReadonlySet<number>,
  rowIds: ManifestRowIds = { next: descriptor.firstRowId },
): IterableIterator<NormalizedManifestEntry, void, unknown> {
  const version = manifestVersion(container, descriptor);
  const node = manifestSchemaResolver(container.schema);
  const entryNode = node(container.schema);
  const readFile = manifestDataFileReader(
    entryNode, node, descriptor, spec, version, includeMetrics, selectedMetrics,
    rowIds,
  );
  let entryFields: AvroFieldIndex | undefined;
  let entryReader: ReturnType<typeof manifestFieldReader> | undefined;
  for (const row of container.records) {
    const entry = (entryFields ??= avroRecordFieldIndex(
      entryNode, entryFieldIds,
    ));
    const reader = (entryReader ??= manifestFieldReader(entry));
    reader.bind(row);
    const getEntry = reader.get;
    const status = manifestEntryStatus(getEntry(manifestField.status));
    const file = readFile(entry, getEntry, status);
    const inheritedSequence =
      descriptor.sequenceNumber === 0n || status === EntryStatus.Added
        ? descriptor.sequenceNumber
        : null;
    const snapshotId = nullableLong(
      getEntry(manifestField.snapshotId), 'entry snapshot ID',
    );
    const fileSequenceNumber = optionalNonnegativeLong(
      getEntry(manifestField.fileSequenceNumber), 'file sequence number',
    ) ?? inheritedSequence;
    const dataSequenceNumber = optionalNonnegativeLong(
      getEntry(manifestField.sequenceNumber), 'data sequence number',
    ) ?? inheritedSequence;
    if (version >= 2) {
      validateEntrySequenceOrder(
        file.path, dataSequenceNumber, fileSequenceNumber,
        descriptor.sequenceNumber, 'CORRUPT_DATA',
      );
    }
    yield {
      status,
      snapshotId: snapshotId ?? descriptor.snapshotId,
      dataSequenceNumber,
      fileSequenceNumber,
      ...(version >= 2 && fileSequenceNumber === null && {
        [legacyFileSequence]: status === EntryStatus.Existing
          ? snapshotId : null,
      }),
      file,
    };
  }
}

function manifestVersion(
  container: AvroContainer,
  descriptor: ManifestDescriptor,
): number {
  const version = Number(
    container.metadata['format-version']?.toString('utf8') ?? '1',
  );
  if (![1, 2, 3].includes(version)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported manifest format version ${version}`,
    );
  }
  const specId = avroManifestSpecId(container.metadata);
  if (specId !== undefined && specId !== descriptor.partitionSpecId) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Manifest partition spec does not match its list',
    );
  }
  return version;
}

type AvroFieldIndex = ReturnType<typeof avroRecordFieldIndex>;
type AvroFieldReader = ReturnType<typeof avroFieldReader>;
type ManifestSchemaResolver = ReturnType<typeof manifestSchemaResolver>;

function manifestFieldReader(fields: AvroFieldIndex) {
  const names: (string | undefined)[] = [];
  for (const [id, field] of fields) {
    if (id >= 0 && id <= manifestField.contentSize) {
      names[id] = field.name;
    }
  }
  let row: Record<string, unknown>;
  return {
    bind(value: unknown) {
      return (row = object(value, 'Avro row'));
    },
    get(id: number): unknown {
      const name = names[id];
      return name === undefined ? undefined : row[name];
    },
  };
}

function dataFileFields(
  entry: AvroFieldIndex, entryNode: AvroNode, node: ManifestSchemaResolver,
) {
  const file = entry.get(manifestField.dataFile);
  if (!file) {
    throw new IcebergError('CORRUPT_DATA', 'Manifest entry missing data file');
  }
  const fileNode = node(file.type, entryNode);
  const fields = avroRecordFieldIndex(fileNode, fileFieldIds);
  const remap = manifestFileFieldRemap(fields);
  return { fileNode, fields, reader: manifestFieldReader(fields), remap };
}

const readEqualityId = (item: unknown) => integer(item, 'equality field ID');
const readSplitOffset = (item: unknown) => nonnegative(item, 'split offset');

function manifestDataFileReader(
  entryNode: AvroNode,
  node: ManifestSchemaResolver,
  descriptor: ManifestDescriptor,
  spec: PartitionSpec,
  version: number,
  includeMetrics: boolean | 'projected' | 'compact-projected',
  selectedMetrics: ReadonlySet<number> | undefined,
  rowIds: ManifestRowIds,
): (
  entry: AvroFieldIndex,
  getEntry: AvroFieldReader,
  status: EntryStatus,
) => ContentFile {
  const readPartition = manifestPartitionReader(node, spec);
  const legacy = descriptor.legacyAbsolutePaths;
  const prefix = legacy === true ? undefined : legacy;
  let shape: ReturnType<typeof dataFileFields> | undefined;
  return (entry, getEntry, status) => {
    const { fileNode, fields, reader, remap } =
      (shape ??= dataFileFields(entry, entryNode, node));
    const row = reader.bind(getEntry(manifestField.dataFile));
    const raw = remap ? remap(row) : row;
    const get = reader.get;
    const recordCount = nonnegative(
      raw.record_count, 'record count',
    );
    const content = manifestFileContent(
      raw.content ?? FileContent.Data, descriptor.content,
    );
    let firstRowId = optionalNonnegativeLong(
      raw.first_row_id, 'file first row ID',
    );
    if (content !== FileContent.Data && firstRowId !== null) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'A delete file cannot have a first row ID',
      );
    }
    if (
      content === FileContent.Data &&
      status !== EntryStatus.Deleted &&
      firstRowId === null
    ) {
      firstRowId = inheritRowId(rowIds, recordCount);
    }
    const partition = readPartition(fileNode, fields, get);
    const format = manifestFileFormat(
      string(raw.file_format, 'file format'),
    );
    const path = string(raw.file_path, 'file path');
    const referencedFile = raw.referenced_data_file;
    const reference =
      referencedFile == null ? null : string(referencedFile, 'referenced file');
    const fileContent: ContentFileDescriptor = {
      content,
      path: legacy
        ? legacyAbsoluteMetadataPath(path, prefix)
        : path,
      format,
      partition,
      recordCount,
      fileSize: nonnegative(raw.file_size_in_bytes, 'file size'),
      sortOrderId: content === FileContent.PositionDeletes
        ? null
        : nullableInt(raw.sort_order_id, 'sort order ID'),
      firstRowId,
      equalityIds: nullableArray(
        raw.equality_ids,
        readEqualityId,
        'equality IDs',
      ),
      referencedDataFile:
        legacy && reference !== null
          ? legacyAbsoluteMetadataPath(reference, prefix)
          : reference,
      contentOffset: nullableLong(
        raw.content_offset, 'content offset',
      ),
      contentSize: nullableLong(raw.content_size_in_bytes, 'content size'),
      keyMetadata: bytesOrNull(raw.key_metadata),
      splitOffsets: nullableArray(
        raw.split_offsets,
        readSplitOffset,
        'split offsets',
      ),
    };
    if (
      legacy && content === FileContent.PositionDeletes && format !== 'PUFFIN'
    ) {
      fileContent.legacyAbsolutePaths = legacy;
    }
    if (format === 'PUFFIN' && reference !== null &&
      reference !== fileContent.referencedDataFile) {
      v4VectorDataLocations.set(fileContent, reference);
    }
    validateManifestContentFile(fileContent, version);
    if (includeMetrics) {
      readFileMetrics(
        fileContent, get, fields, node, fileNode, selectedMetrics,
        includeMetrics !== true, includeMetrics === 'compact-projected',
      );
    } else {
      Object.assign(fileContent, absentFileMetrics);
    }
    return fileContent;
  };
}

function manifestFileContent(
  content: unknown,
  expectedContent: ManifestFile['content'],
): FileContent {
  if (
    !isFileContent(content) ||
    manifestContentForFile(content) !== expectedContent
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected file content ${content}`,
    );
  }
  return content;
}

function manifestPartitionLayout(
  fileNode: AvroNode,
  fields: AvroFieldIndex,
  node: ManifestSchemaResolver,
  spec: PartitionSpec,
) {
  const partitionData = fields.get(manifestField.partition);
  if (!partitionData) {
    throw new IcebergError('CORRUPT_DATA', 'Missing manifest partition tuple');
  }
  const partitionNode = node(partitionData.type, fileNode);
  return {
    partitionNode,
    partitionFields: avroRecordFieldIndex(
      partitionNode, partitionFieldIds(spec),
    ),
  };
}

function manifestPartitionReader(
  node: ManifestSchemaResolver,
  spec: PartitionSpec,
): (
  fileNode: AvroNode,
  fields: AvroFieldIndex,
  get: AvroFieldReader,
) => Partition {
  let layout: ReturnType<typeof manifestPartitionLayout> | undefined;
  return (fileNode, fields, get) => {
    const { partitionNode, partitionFields } =
      (layout ??= manifestPartitionLayout(fileNode, fields, node, spec));
    const tuple = get(manifestField.partition);
    if (spec.fields.length) {
      const getPartition = avroFieldReader(tuple, partitionFields);
      return Object.fromEntries(
        spec.fields.map((field) => {
          const partitionFieldId = field['field-id'];
          const physical = partitionFields.get(partitionFieldId);
          if (!physical) {
            throw new IcebergError(
              'CORRUPT_DATA',
              `Missing partition field ID ${partitionFieldId}`,
            );
          }
          return [
            field.name,
            partitionValue(
              node(physical.type, partitionNode),
              getPartition(partitionFieldId),
            ),
          ];
        }),
      );
    }
    object(tuple, 'Avro row');
    return {};
  };
}
