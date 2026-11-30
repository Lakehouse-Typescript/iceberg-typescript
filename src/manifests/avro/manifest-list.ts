import { isManifestContent, ManifestContent } from '../wire.js';
import type { FormatVersion, Snapshot } from '../../metadata/index.js';
import type { AvroSchema } from '../../avro/index.js';
import {
  avroField,
  record,
  avroRecordFieldIndex,
  avroFieldReader,
} from '../../avro/record-schema.js';
import { prepareAvroWriter, decodeInternalAvro } from '../../avro/container.js';
import { IcebergError } from '../../errors.js';
import type { ReadLimits } from '../../io/read-limits.js';
import { isArray, string, integer, asLong } from '../../metadata/values.js';
import { legacyAbsoluteMetadataPath } from '../../metadata/location.js';
import { bytesForAvro, list } from './field-encoding.js';
import {
  bytesOrNull,
  nonnegative,
  optionalNonnegativeLong,
  optionalCount,
} from '../field-validation.js';
import type { ManifestWriter } from './write-entries.js';
import type { ManifestFile, PartitionSummary } from '../model.js';
import { manifestSchemaResolver } from './partition-layout.js';
import { listFieldIds, summaryFieldIds } from './field-ids.js';

function manifestListSchema(version: FormatVersion): AvroSchema {
  const required = version >= 2;
  const fields = [
    avroField('manifest_path', 500, 'string'),
    avroField('manifest_length', 501, 'long'),
    avroField('partition_spec_id', 502, 'int'),
    avroField('added_snapshot_id', 503, 'long'),
    avroField('added_files_count', 504, 'int', required),
    avroField('existing_files_count', 505, 'int', required),
    avroField('deleted_files_count', 506, 'int', required),
    avroField('added_rows_count', 512, 'long', required),
    avroField('existing_rows_count', 513, 'long', required),
    avroField('deleted_rows_count', 514, 'long', required),
    avroField(
      'partitions',
      507,
      list(
        record('r508', [
          avroField('contains_null', 509, 'boolean'),
          avroField('contains_nan', 518, 'boolean', false),
          avroField('lower_bound', 510, 'bytes', false),
          avroField('upper_bound', 511, 'bytes', false),
        ]),
        508,
      ),
      false,
    ),
    avroField('key_metadata', 519, 'bytes', false),
  ];
  if (version >= 2) {
    fields.splice(
      3,
      0,
      avroField('content', 517, 'int'),
      avroField('sequence_number', 515, 'long'),
      avroField('min_sequence_number', 516, 'long'),
    );
  }
  if (version >= 3) {
    fields.push(avroField('first_row_id', 520, 'long', false));
  }
  return record('manifest_file', fields);
}
const manifestListWriters = new Map<FormatVersion, ManifestWriter>();
type ManifestListLayout = 'sequenced' | 'lineage';
const manifestListHeaders = new WeakMap<ManifestFile[], {
  layout: ManifestListLayout | undefined;
  snapshotId: string | undefined;
  sequenceNumber: string | undefined;
  firstRowId: string | undefined;
}>();
const requiredSequencedFields = new Map([
  [504, 'added_files_count'],
  [505, 'existing_files_count'],
  [506, 'deleted_files_count'],
  [512, 'added_rows_count'],
  [513, 'existing_rows_count'],
  [514, 'deleted_rows_count'],
  [515, 'sequence_number'],
  [516, 'min_sequence_number'],
  [517, 'content'],
]);

function missingManifestListField(id: number): IcebergError {
  return new IcebergError(
    'CORRUPT_DATA',
    `Missing manifest list field ${requiredSequencedFields.get(id)}`,
  );
}

function readPartitionSummary(
  get: ReturnType<typeof avroFieldReader>,
): PartitionSummary {
  const containsNull = get(509);
  const containsNaN = get(518) ?? null;
  if (
    typeof containsNull !== 'boolean' ||
    (containsNaN !== null && typeof containsNaN !== 'boolean')
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid partition summary');
  }
  const lower = get(510);
  const upper = get(511);
  return {
    containsNull,
    containsNaN,
    ...(lower === undefined || upper === undefined
      ? { boundsOmitted: true } : {}),
    lowerBound: bytesOrNull(lower),
    upperBound: bytesOrNull(upper),
  };
}

function writePartitionSummaries(partitions: ManifestFile['partitions']) {
  // The writer schema contains both bounds. Omit incomplete summaries to
  // avoid turning absent fields into an explicit all-null summary.
  if (!partitions || partitions.some((part) => part.boundsOmitted)) {
    return null;
  }
  return partitions.map((part) => ({
    contains_null: part.containsNull,
    contains_nan: part.containsNaN,
    lower_bound: bytesForAvro(part.lowerBound),
    upper_bound: bytesForAvro(part.upperBound),
  }));
}

function manifestListIsSequenced(
  version: string | undefined,
  hasSequenceHeader: boolean,
  fields: ReadonlyMap<number, unknown>,
): boolean {
  if (version !== undefined && !['1', '2', '3', '4'].includes(version)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported manifest list format version ${version}`,
    );
  }
  const sequenced = version === undefined
    ? hasSequenceHeader || fields.has(515) || fields.has(516) || fields.has(520)
    : version !== '1';
  if (sequenced) {
    for (const id of requiredSequencedFields.keys()) {
      if (!fields.has(id)) {
        throw missingManifestListField(id);
      }
    }
  }
  return sequenced;
}

function validateManifestSequenceRange(
  sequence: bigint,
  minimum: bigint,
  code: 'CORRUPT_DATA' | 'INVALID_ARGUMENT',
): void {
  if (sequence < 0n || minimum < 0n) {
    throw new IcebergError(code, 'Negative manifest sequence number');
  }
  if (minimum > sequence) {
    throw new IcebergError(
      code,
      'Manifest minimum sequence number exceeds its sequence number',
    );
  }
}

function validateManifestSequences(
  manifests: readonly ManifestFile[],
  sequence: bigint,
  code: 'CORRUPT_DATA' | 'INVALID_ARGUMENT',
): void {
  for (const manifest of manifests) {
    if (manifest.sequenceNumber > sequence) {
      throw new IcebergError(
        code,
        `Manifest ${manifest.path} sequence number ${manifest.sequenceNumber}` +
          ` exceeds snapshot sequence number ${sequence}`,
      );
    }
  }
}

export function validateSnapshotManifestList(
  snapshot: Snapshot, manifests: ManifestFile[],
): void {
  const sequence = snapshot['sequence-number'] ?? 0n;
  const header = manifestListHeaders.get(manifests);
  const layout = header?.layout;
  const sequenced = layout !== undefined;
  if (sequenced && sequence === 0n) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Snapshot ${snapshot['snapshot-id']} requires a positive sequence-number`,
    );
  }
  if (sequence > 0n && !sequenced) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Snapshot ${snapshot['snapshot-id']} references a v1 manifest list`,
    );
  }
  if (header) {
    if (
      (header.snapshotId !== undefined &&
        header.snapshotId !== String(snapshot['snapshot-id'])) ||
      (header.sequenceNumber !== undefined &&
        header.sequenceNumber !== String(sequence)) ||
      (header.firstRowId !== undefined &&
        snapshot['first-row-id'] !== undefined &&
        header.firstRowId !== String(snapshot['first-row-id']))
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Manifest list header does not match snapshot ' +
          String(snapshot['snapshot-id']),
      );
    }
  }
  if (sequenced) {
    validateManifestSequences(manifests, sequence, 'CORRUPT_DATA');
  }
  if (
    layout === 'lineage' &&
    (snapshot['first-row-id'] === undefined ||
      snapshot['added-rows'] === undefined)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Snapshot ${snapshot['snapshot-id']}` +
        ' requires first-row-id and added-rows',
    );
  }
  if (snapshot['first-row-id'] !== undefined && layout !== 'lineage') {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Snapshot ${snapshot['snapshot-id']} requires a lineage manifest list`,
    );
  }
  if (layout === 'lineage') {
    for (const manifest of manifests) {
      if (manifest.content === ManifestContent.Data &&
        manifest.firstRowId === null) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing first row ID for data manifest ${manifest.path}`,
        );
      }
    }
  }
}

function rowIdEnd(manifest: ManifestFile, start: bigint): bigint {
  return asLong(
    start + nonnegative(manifest.addedRowsCount, 'added rows') +
      nonnegative(manifest.existingRowsCount, 'existing rows'),
    'next row ID',
  );
}

function nextUnassignedRowId(
  manifests: ManifestFile[], firstRowId: bigint | undefined,
): bigint | undefined {
  if (firstRowId === undefined || !manifests.some((manifest) =>
    manifest.content === ManifestContent.Data && manifest.firstRowId == null
  )) {
    return firstRowId;
  }
  let next = firstRowId;
  // Reserve preassigned ranges from this allocation before filling gaps.
  for (const manifest of manifests) {
    const start = manifest.firstRowId;
    if (
      manifest.content === ManifestContent.Data &&
      start != null && start >= firstRowId
    ) {
      const end = rowIdEnd(manifest, start);
      if (end > next) {
        next = end;
      }
    }
  }
  return next;
}

export function encodeManifestList(
  version: FormatVersion,
  snapshotId: bigint,
  parentId: bigint | undefined,
  sequence: bigint,
  manifests: ManifestFile[],
  firstRowId?: bigint,
): Buffer {
  if (version === 1 && sequence !== 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid sequence number for v1 manifest list: ${sequence}`,
    );
  }
  if (version === 1 && manifests.some(({ content }) =>
    content !== ManifestContent.Data)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Iceberg v1 manifest lists can only contain data manifests',
    );
  }
  const header: Record<string, string> = {
    'snapshot-id': String(snapshotId),
    'parent-snapshot-id': parentId === undefined ? 'null' : String(parentId),
    'format-version': String(version),
  };
  if (version >= 2) {
    if (sequence <= 0n) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Snapshot sequence number must be positive',
      );
    }
    for (const manifest of manifests) {
      validateManifestSequenceRange(
        manifest.sequenceNumber, manifest.minSequenceNumber, 'INVALID_ARGUMENT',
      );
    }
    validateManifestSequences(manifests, sequence, 'INVALID_ARGUMENT');
    header['sequence-number'] = String(sequence);
  }
  if (version >= 3 && firstRowId !== undefined) {
    header['first-row-id'] = String(nonnegative(firstRowId, 'first row ID'));
  }
  let nextRowId = version >= 3
    ? nextUnassignedRowId(manifests, firstRowId) : undefined;
  const entries = version >= 3 ? manifests.map((manifest) => {
    if (manifest.content !== ManifestContent.Data) {
      if (manifest.firstRowId != null) {
        throw new IcebergError(
          'INVALID_ARGUMENT', 'A delete manifest cannot have a first row ID',
        );
      }
      return manifest;
    }
    if (manifest.firstRowId != null) {
      nonnegative(manifest.firstRowId, 'manifest first row ID');
      return manifest;
    }
    if (nextRowId === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing first row ID for data manifest ${manifest.path}`,
      );
    }
    const assigned = { ...manifest, firstRowId: nextRowId };
    nextRowId = rowIdEnd(manifest, nextRowId);
    return assigned;
  }) : manifests;
  let write = manifestListWriters.get(version);
  if (!write) {
    write = prepareAvroWriter(manifestListSchema(version));
    manifestListWriters.set(version, write);
  }
  return write(
    entries,
    (manifest) => ({
      manifest_path: manifest.path,
      manifest_length: manifest.length,
      partition_spec_id: manifest.partitionSpecId,
      added_snapshot_id: manifest.snapshotId,
      content: manifest.content,
      sequence_number: manifest.sequenceNumber,
      min_sequence_number: manifest.minSequenceNumber,
      added_files_count: manifest.addedFilesCount,
      existing_files_count: manifest.existingFilesCount,
      deleted_files_count: manifest.deletedFilesCount,
      added_rows_count: manifest.addedRowsCount,
      existing_rows_count: manifest.existingRowsCount,
      deleted_rows_count: manifest.deletedRowsCount,
      partitions: writePartitionSummaries(manifest.partitions),
      key_metadata: bytesForAvro(manifest.keyMetadata),
      first_row_id: manifest.firstRowId,
    }),
    header,
    'deflate',
  );
}

export function readManifestList(
  input: Uint8Array,
  legacyAbsolutePaths: boolean | string = false,
  readLimits?: ReadLimits,
): ManifestFile[] {
  const container = decodeInternalAvro(input, undefined, readLimits);
  const version = container.metadata['format-version']?.toString('utf8');
  const preview = version === '4';
  const node = manifestSchemaResolver(container.schema);
  const root = node(container.schema);
  const fields = avroRecordFieldIndex(root, listFieldIds);
  const sequenced = manifestListIsSequenced(
    version, container.metadata['sequence-number'] !== undefined, fields,
  );
  let summaryFields: ReturnType<typeof avroRecordFieldIndex> | undefined;
  const manifests = Array.from(container.records, (row): ManifestFile => {
    const get = avroFieldReader(row, fields);
    const required = (id: number): unknown => {
      const value = get(id);
      if (sequenced && value == null) {
        throw missingManifestListField(id);
      }
      return value;
    };
    const content = required(517) ?? ManifestContent.Data;
    if (
      !isManifestContent(content) ||
      (!sequenced && content !== ManifestContent.Data)
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Invalid manifest content ${content}`,
      );
    }
    const list = fields.get(507);
    const summaries = get(507);
    let partitions: PartitionSummary[] | null = null;
    if (list && summaries != null) {
      const array = node(list.type, root);
      if (array.type !== 'array' || !array.items || !isArray(summaries)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid manifest partition summaries',
        );
      }
      const items = node(array.items, array);
      partitions = summaries.map((summary) => readPartitionSummary(
        avroFieldReader(
          summary,
          (summaryFields ??= avroRecordFieldIndex(items, summaryFieldIds)),
        ),
      ));
    }
    const sequenceNumber = sequenced
      ? asLong(required(515), 'manifest sequence number') : 0n;
    const minSequenceNumber = sequenced
      ? asLong(required(516), 'manifest minimum sequence number') : 0n;
    validateManifestSequenceRange(
      sequenceNumber, minSequenceNumber, 'CORRUPT_DATA',
    );
    const firstRowId = optionalNonnegativeLong(
      get(520),
      'manifest first row ID',
    );
    if (content !== ManifestContent.Data && firstRowId !== null) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'A delete manifest cannot have a first row ID',
      );
    }
    const path = string(get(500), 'manifest path');
    const prefix = typeof legacyAbsolutePaths === 'string'
      ? legacyAbsolutePaths
      : undefined;
    return {
      path: legacyAbsolutePaths
        ? legacyAbsoluteMetadataPath(path, prefix)
        : path,
      length: nonnegative(get(501), 'manifest length'),
      partitionSpecId: integer(get(502), 'manifest spec ID'),
      content,
      sequenceNumber,
      minSequenceNumber,
      snapshotId: asLong(get(503), 'manifest snapshot ID'),
      addedFilesCount: optionalCount(required(504), 'added files'),
      existingFilesCount: optionalCount(required(505), 'existing files'),
      deletedFilesCount: optionalCount(required(506), 'deleted files'),
      addedRowsCount: optionalNonnegativeLong(required(512), 'added rows'),
      existingRowsCount: optionalNonnegativeLong(
        required(513), 'existing rows',
      ),
      deletedRowsCount: optionalNonnegativeLong(required(514), 'deleted rows'),
      partitions,
      keyMetadata: bytesOrNull(get(519)),
      firstRowId,
      ...(legacyAbsolutePaths && { legacyAbsolutePaths }),
      ...(preview && { preview: true }),
    };
  });
  const snapshotId = container.metadata['snapshot-id']?.toString('utf8');
  const firstRowId = sequenced
    ? container.metadata['first-row-id']?.toString('utf8') : undefined;
  if (sequenced || snapshotId !== undefined) {
    const lineage = version === '3' || preview || fields.has(520) ||
      firstRowId !== undefined;
    const layout = lineage ? 'lineage' : 'sequenced';
    manifestListHeaders.set(manifests, {
      layout: sequenced ? layout : undefined,
      snapshotId,
      sequenceNumber: sequenced
        ? container.metadata['sequence-number']?.toString('utf8') : undefined,
      firstRowId,
    });
  }
  return manifests;
}
