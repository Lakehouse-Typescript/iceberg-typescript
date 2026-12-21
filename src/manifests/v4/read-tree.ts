import { ManifestContent, TrackedContent } from '../wire.js';
import { IcebergError } from '../../errors.js';
import { readEncrypted, unwrapRootManifestKey, unwrapSnapshotKey }
  from '../../encryption/index.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import { readWholeFile } from '../../io/files/file-io.js';
import { decodeAvroManifest, manifestPartitionSpecId }
  from '../avro/read-entries.js';
import { EntryStatus } from '../model.js';
import type {
  LoadedManifest,
  NormalizedManifestEntry,
  ManifestReadDescriptor,
} from '../model.js';
import { readManifestBytes } from '../read-manifest.js';
import { readManifestBatches, type ManifestRead } from '../read-batches.js';
import { decodeMumblingBitmap } from '../../deletes/mumbling-bitmap.js';
import {
  schemaFor,
  specsFor,
  transformSourceIds,
} from '../../metadata/index.js';
import { asLong } from '../../metadata/schema/values.js';
import type {
  Field,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { legacyPathPrefix, resolveMetadataPath }
  from '../../metadata/location.js';
import type { PredicateMetrics } from '../../predicate/index.js';
import { isKnownTransform, transformType } from '../../values/index.js';
import { readRows } from '../../io/read/data-file.js';
import { columnFileDescriptor, columnFileProjection }
  from '../../io/files/column-file.js';
import { V4FileStatistics } from './file-statistics.js';
import { v4Field } from './stats-schema.js';
import { dataManifests, entryCounts } from './groups.js';
import { liveTracking } from './data-files.js';
import { decodeV4Manifest } from './codec.js';
import type { V4ColumnFile, V4TrackedFile, V4Tracking } from './codec.js';
import type { V4TrackedManifestFile } from './types.js';
import { matchesV4Leaf } from './leaf-predicate.js';

export { liveTracking, v4DataEntry, v4DataSpec } from './data-files.js';

type DecodedManifest = Awaited<ReturnType<typeof decodeV4Manifest>>;
export async function readV4Root(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  encryption?: EncryptionOptions,
  readLimits?: ReadLimits,
  statsFields?: ReadonlySet<number>,
): Promise<DecodedManifest & { path: string; length: bigint }> {
  const root = snapshot['root-manifest'];
  if (root === undefined) {
    throw new IcebergError('INVALID_METADATA', 'Missing v4 root manifest');
  }
  const path = resolveMetadataPath(table.location, root);
  const keyId = snapshot['key-id'];
  const encryptedMetadata = snapshot['encrypted-key-metadata'];
  let bytes: Uint8Array;
  if (encryptedMetadata !== undefined) {
    const key = await unwrapRootManifestKey(
      table, encryptedMetadata, snapshot['encrypted-by-id'], encryption,
    );
    bytes = await readEncrypted(io, path, key);
  } else if (keyId !== undefined) {
    bytes = await readEncrypted(
      io, path, await unwrapSnapshotKey(table, keyId, encryption),
    );
  } else {
    bytes = await readWholeFile(io, path);
  }
  const manifest = await decodeV4Manifest(
    bytes, undefined, readLimits, statsFields,
  );
  for (const file of manifest.files) {
    validateRootTracking(file);
  }
  const timestamp = asLong(
    asLong(snapshot['timestamp-ms'], 'snapshot timestamp') * 1000n,
    'snapshot timestamp',
  );
  return {
    ...manifest,
    files: manifest.files.map((file) => ({
      ...file,
      tracking: {
        ...file.tracking,
        snapshotTimestamp: file.tracking.snapshotTimestamp ?? timestamp,
      },
    })),
    path,
    length: BigInt(bytes.byteLength),
  };
}

type RootTracking = V4Tracking & {
  snapshotId: bigint;
  dataSequenceNumber: bigint;
  fileSequenceNumber: bigint;
};

function validateRootTracking(
  file: V4TrackedFile,
): asserts file is V4TrackedFile & { tracking: RootTracking } {
  const { snapshotId, dataSequenceNumber, fileSequenceNumber, firstRowId } =
    file.tracking;
  if (
    snapshotId === undefined ||
    dataSequenceNumber === undefined ||
    fileSequenceNumber === undefined ||
    (file.contentType === TrackedContent.DeleteManifest
      ? firstRowId !== undefined
      : firstRowId === undefined)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Incomplete manifest entry ${file.location}`,
    );
  }
}

function trackedManifestDescriptor(
  table: TableMetadata,
  file: V4TrackedManifestFile,
  specId: number,
): ManifestReadDescriptor {
  validateRootTracking(file);
  const info = file.manifestInfo;
  const { snapshotId, dataSequenceNumber, firstRowId, snapshotTimestamp } =
    file.tracking;
  const path = resolveMetadataPath(table.location, file.location);
  return {
    path,
    length: file.fileSize,
    partitionSpecId: specId,
    snapshotId,
    ...(snapshotTimestamp !== undefined && { snapshotTimestamp }),
    content: file.contentType === TrackedContent.DataManifest
      ? ManifestContent.Data
      : ManifestContent.Deletes,
    sequenceNumber: dataSequenceNumber,
    minSequenceNumber: info.minSequenceNumber,
    addedFilesCount: info.addedFilesCount,
    existingFilesCount: info.existingFilesCount + info.modifiedFilesCount,
    deletedFilesCount: info.deletedFilesCount + info.replacedFilesCount,
    addedRowsCount: info.addedRowsCount,
    existingRowsCount: info.existingRowsCount + info.modifiedRowsCount,
    deletedRowsCount: info.deletedRowsCount + info.replacedRowsCount,
    partitions: null,
    keyMetadata: file.keyMetadata ?? null,
    firstRowId: firstRowId ?? null,
    ...(info.formatVersion === 0 && {
      legacyAbsolutePaths: legacyPathPrefix(path),
    }),
  };
}

export async function readV4Leaf(
  io: FileIO,
  table: TableMetadata,
  file: V4TrackedFile,
  readLimits?: ReadLimits,
  statsFields?: ReadonlySet<number>,
): Promise<DecodedManifest> {
  if (
    file.manifestInfo?.formatVersion !== 4 ||
    file.contentType !== TrackedContent.DataManifest ||
    file.fileFormat !== 'PARQUET'
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid v4 leaf manifest ${file.location}`,
    );
  }
  const bytes = await readManifestBytes(
    io,
    trackedManifestDescriptor(table, file, file.specId ?? 0),
  );
  const columns = file.columnFiles?.length
    ? leafColumnOverlay(io, table, file, file.columnFiles, readLimits)
    : undefined;
  const manifest = await decodeV4Manifest(
    bytes, columns, readLimits, statsFields,
  );
  const info = file.manifestInfo;
  if (BigInt(manifest.files.length) !== file.recordCount) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Leaf manifest entry count does not match record_count: ${file.location}`,
    );
  }
  const counts: [number, number, number, number, number] = [
    info.existingFilesCount, info.addedFilesCount, info.deletedFilesCount,
    info.replacedFilesCount, info.modifiedFilesCount,
  ];
  const rows: [bigint, bigint, bigint, bigint, bigint] = [
    info.existingRowsCount, info.addedRowsCount, info.deletedRowsCount,
    info.replacedRowsCount, info.modifiedRowsCount,
  ];
  // Compare the leaf entries before applying the root's position mask.
  for (const entry of manifest.files) {
    const status = entry.tracking.status;
    counts[status] = counts[status] - 1;
    rows[status] = rows[status] - entry.recordCount;
  }
  if (
    counts.some((count) => count !== 0) || rows.some((count) => count !== 0n)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Leaf manifest status counts disagree with root entry: ${file.location}`,
    );
  }
  return manifest;
}

function leafColumnOverlay(
  io: FileIO,
  table: TableMetadata,
  file: V4TrackedFile,
  columns: readonly V4ColumnFile[],
  readLimits: ReadLimits | undefined,
): NonNullable<Parameters<typeof decodeV4Manifest>[1]> {
  const partitionFields: Field[] = [];
  const specs = specsFor(table).filter(
    (spec) => file.specId === undefined || spec['spec-id'] === file.specId,
  );
  for (const spec of specs) {
    for (const field of spec.fields) {
      const [id, ...rest] = transformSourceIds(field);
      if (
        id === undefined ||
        rest.length ||
        !isKnownTransform(field.transform)
      ) {
        continue;
      }
      for (const schema of table.schemas ?? [schemaFor(table)]) {
        const source = fieldPath(schema.fields, id)?.at(-1);
        const type = source && transformType(field.transform, source.type);
        if (type && type !== 'unknown') {
          partitionFields.push(
            v4Field(field['field-id'], field.name, type),
          );
        }
      }
    }
  }
  return {
    files: columns,
    recordCount: file.recordCount,
    partitionFields,
    statsLayout: new V4FileStatistics(table).overlayLayout(),
    open: (schema, column) =>
      readRows(
        io,
        columnFileDescriptor(
          column, file.recordCount,
          resolveMetadataPath(table.location, column.location),
        ),
        schema,
        columnFileProjection(column, readLimits && { readLimits }),
      ),
  };
}

function applyPositionMask(
  entries: NormalizedManifestEntry[],
  tracking: V4TrackedFile['tracking'],
  bitmapBytes: Uint8Array | undefined,
): NormalizedManifestEntry[] {
  if (bitmapBytes === undefined) {
    return entries;
  }
  const mask = decodeMumblingBitmap(bitmapBytes);
  const deleted =
    tracking.deletedPositions &&
    decodeMumblingBitmap(tracking.deletedPositions);
  const replaced =
    tracking.replacedPositions &&
    decodeMumblingBitmap(tracking.replacedPositions);
  if (mask.lastPosition >= entries.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Manifest deletion vector exceeds leaf entry count',
    );
  }
  return entries.map((entry, index) => {
    const position = BigInt(index);
    if (!mask.has(position)) {
      return entry;
    }
    const changed = deleted?.has(position) || replaced?.has(position);
    return {
      ...entry,
      status: EntryStatus.Deleted,
      snapshotId: changed
        ? (tracking.modifiedSnapshotId ?? entry.snapshotId)
        : entry.snapshotId,
    };
  });
}

export async function loadV4LegacyManifest(
  io: FileIO,
  table: TableMetadata,
  file: V4TrackedManifestFile,
  readLimits?: ReadLimits,
): Promise<{ descriptor: ManifestReadDescriptor; loaded: LoadedManifest }> {
  const path = resolveMetadataPath(table.location, file.location);
  let bytes: Uint8Array | undefined;
  let specId = file.specId;
  if (specId === undefined) {
    bytes = file.keyMetadata
      ? await readEncrypted(io, path, file.keyMetadata, file.fileSize)
      : await readWholeFile(io, path, file.fileSize);
    specId = manifestPartitionSpecId(bytes, path, table);
  }
  const descriptor = trackedManifestDescriptor(table, file, specId);
  const spec = specsFor(table).find(
    (candidate) => candidate['spec-id'] === specId,
  );
  if (!spec) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Unknown manifest partition spec ${specId}`,
    );
  }
  const loaded = decodeAvroManifest(
    bytes ?? (await readManifestBytes(io, descriptor)),
    descriptor,
    spec,
    table,
    false,
    readLimits,
  );
  if (file.manifestInfo?.dv) {
    const entries = applyPositionMask(
      loaded.entries,
      file.tracking,
      file.manifestInfo.dv,
    );
    const counts = entryCounts(entries);
    descriptor.addedFilesCount = counts.addedFilesCount;
    descriptor.existingFilesCount = counts.existingFilesCount;
    descriptor.deletedFilesCount = counts.deletedFilesCount;
    descriptor.addedRowsCount = counts.addedRowsCount;
    descriptor.existingRowsCount = counts.existingRowsCount;
    descriptor.deletedRowsCount = counts.deletedRowsCount;
    descriptor.sourceKey = JSON.stringify([
      path,
      Buffer.from(file.manifestInfo.dv).toString('base64'),
    ]);
    descriptor.decoded = {
      entries,
      ...(loaded.historicalLayout && {
        historicalLayout: loaded.historicalLayout,
      }),
    };
  }
  return { descriptor, loaded: descriptor.decoded ?? loaded };
}

export interface V4ManifestPlanning {
  verifyManifests?: boolean | undefined;
  statsFields?: ReadonlySet<number> | undefined;
  mayReadLeaf?: ((metrics: PredicateMetrics) => boolean) | undefined;
  skippedLeaf?: ((files?: number) => void) | undefined;
}

export async function readV4SnapshotManifests(
  ...args: Parameters<typeof readV4SnapshotManifestReads>
): Promise<ManifestReadDescriptor[]> {
  const reads = await readV4SnapshotManifestReads(...args);
  const manifests: ManifestReadDescriptor[] = [];
  for await (const group of readManifestBatches(args[0], reads)) {
    for (const manifest of group) {
      manifests.push(manifest);
    }
  }
  return manifests;
}

export type V4ManifestRead = ManifestRead<ManifestReadDescriptor[]> & {
  content: ManifestContent;
};

export async function readV4SnapshotManifestReads(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  encryption?: EncryptionOptions,
  planning?: V4ManifestPlanning,
  readLimits?: ReadLimits,
  referencedFiles?: Set<string>,
): Promise<V4ManifestRead[]> {
  const { files, path, length, schemaId, partitionFields } = await readV4Root(
    io,
    table,
    snapshot,
    encryption,
    readLimits,
    planning?.statsFields,
  );
  for (const file of files) {
    if (file.contentType === TrackedContent.Data || !liveTracking(file)) {
      continue;
    }
    referencedFiles?.add(resolveMetadataPath(table.location, file.location));
    for (const column of file.columnFiles ?? []) {
      referencedFiles?.add(
        resolveMetadataPath(table.location, column.location),
      );
    }
  }
  const snapshotId = snapshot['snapshot-id'];
  const sequence = snapshot['sequence-number'];
  if (sequence === undefined) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Missing v4 snapshot sequence number',
    );
  }
  const manifests = dataManifests(
    table,
    files.filter((file) => file.contentType === TrackedContent.Data),
    partitionFields,
    path,
    length,
    schemaId,
    snapshotId,
    sequence,
  );
  const reads: V4ManifestRead[] = manifests.length
    ? [{ content: ManifestContent.Data, length: 0n, cached: manifests }]
    : [];
  for (const file of files) {
    if (file.contentType !== TrackedContent.Data && liveTracking(file)) {
      const read = v4ManifestRead(table, file, planning, readLimits);
      if (read) {
        const content = file.contentType === TrackedContent.DeleteManifest
          ? ManifestContent.Deletes : ManifestContent.Data;
        reads.push({ ...read, content });
      }
    }
  }
  return reads;
}

function v4ManifestRead(
  table: TableMetadata,
  file: V4TrackedManifestFile,
  planning: V4ManifestPlanning | undefined,
  readLimits: ReadLimits | undefined,
): ManifestRead<ManifestReadDescriptor[]> | undefined {
  const length = file.fileSize;
  if (file.manifestInfo?.formatVersion === 0) {
    if (file.specId !== undefined && !file.manifestInfo.dv) {
      return {
        length,
        cached: [trackedManifestDescriptor(table, file, file.specId)],
      };
    }
    return {
      length,
      async read(io) {
        const { descriptor } = await loadV4LegacyManifest(
          io, table, file, readLimits,
        );
        return [descriptor];
      },
    };
  }
  if (
    planning && !planning.verifyManifests &&
    !matchesV4Leaf(file, planning.mayReadLeaf)
  ) {
    const info = file.manifestInfo;
    planning.skippedLeaf?.(info && (
      info.addedFilesCount + info.existingFilesCount + info.modifiedFilesCount
    ));
    return;
  }
  return {
    length,
    async read(io) {
      const descriptor = trackedManifestDescriptor(
        table, file, file.specId ?? 0,
      );
      const leaf = await readV4Leaf(
        io, table, file, readLimits, planning?.statsFields,
      );
      return dataManifests(
        table, leaf.files, leaf.partitionFields, descriptor.path,
        descriptor.length, leaf.schemaId, descriptor.snapshotId,
        descriptor.sequenceNumber, file,
      );
    },
  };
}
