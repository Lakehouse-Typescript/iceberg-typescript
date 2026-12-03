import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../../manifests/legacy-specs.js';
import { IcebergError } from '../../errors.js';
import { isDeepStrictEqual } from 'node:util';
import type { EncryptionOptions } from '../../encryption/index.js';
import { withReadSignal } from '../../io/files/file-io.js';
import type { FileIO } from '../../io/files/file-io.js';
import { readManifestBatches } from '../../manifests/read-batches.js';
import type { ManifestRead } from '../../manifests/read-batches.js';
import {
  colocatedDeletionFile,
  EntryStatus,
  FileContent,
  loadManifest,
  manifestKey,
  readManifest,
} from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  ManifestEntry,
  ManifestFile,
} from '../../manifests/index.js';
import { selectSnapshot, partitionSpecsById } from '../../metadata/index.js';
import type {
  LongLike, Snapshot, TableMetadata,
} from '../../metadata/index.js';
import {
  inlineManifestFile,
  loadSnapshotManifests,
} from '../../manifests/snapshot-manifests.js';

export interface SnapshotFileDiffOptions {
  encryption?: EncryptionOptions;
  signal?: AbortSignal;
}

export interface SnapshotFileDiff {
  fromSnapshotId: bigint;
  toSnapshotId: bigint;
  addedDataFiles: ContentFileDescriptor[];
  removedDataFiles: ContentFileDescriptor[];
  modifiedDataFiles: {
    before: ContentFileDescriptor;
    after: ContentFileDescriptor;
  }[];
  addedDeleteFiles: ContentFileDescriptor[];
  removedDeleteFiles: ContentFileDescriptor[];
}

type ManifestSource = ManifestFile | string;

function sourceKey(source: ManifestSource): string {
  return typeof source === 'string' ? source : manifestKey(source);
}

async function manifestSources(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  encryption?: EncryptionOptions,
): Promise<readonly ManifestSource[]> {
  return snapshot['root-manifest'] ||
    snapshot['manifest-list'] ||
    snapshot['key-id'] !== undefined
    ? loadSnapshotManifests(io, snapshot, table, encryption)
    : (snapshot.manifests ?? []);
}

async function exclusiveFiles(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  manifests: readonly ManifestSource[],
  other: ReadonlySet<string>,
  signal?: AbortSignal,
): Promise<Map<string, ContentFileDescriptor>> {
  const specs = partitionSpecsById(table);
  const specFor = (manifest: ManifestFile) => {
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown manifest partition spec ${manifest.partitionSpecId}`,
      );
    }
    return spec;
  };
  const reads: ManifestRead<Iterable<ManifestEntry, void, unknown>>[] = [];
  for (const source of manifests) {
    if (
      other.has(sourceKey(source)) ||
      (typeof source !== 'string' &&
        source.addedFilesCount === 0 &&
        source.existingFilesCount === 0)
    ) {
      continue;
    }
    reads.push({
      length: typeof source === 'string' ? 0n : source.length,
      async read(scoped) {
        if (typeof source !== 'string') {
          return (await loadManifest(scoped, source, specFor(source))).entries;
        }
        const bytes = await scoped.read(source);
        const manifest = inlineManifestFile(
          source,
          bytes,
          snapshot['snapshot-id'],
          table,
          table['format-version'] === 4,
        );
        return readManifest(bytes, manifest, specFor(manifest));
      },
    });
  }
  const files = new Map<string, ContentFileDescriptor>();
  const remember = (file: ContentFileDescriptor): void => {
    const path = file.path;
    if (!path) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing content file path in snapshot diff',
      );
    }
    if (
      file.format === 'PUFFIN' &&
      (!file.referencedDataFile ||
        file.contentOffset == null ||
        file.contentOffset < 0n ||
        file.contentSize == null ||
        file.contentSize <= 0n)
    ) {
      throw new IcebergError('CORRUPT_DATA', `Invalid deletion vector ${path}`);
    }
    const key = JSON.stringify([
      path,
      file.contentOffset?.toString(),
      file.contentSize?.toString(),
    ]);
    if (files.has(key)) {
      throw new IcebergError('CORRUPT_DATA', `Duplicate live file ${path}`);
    }
    files.set(key, file);
  };
  for await (const entries of readManifestBatches(io, reads)) {
    for (const { status, file } of entries) {
      signal?.throwIfAborted();
      if (status !== EntryStatus.Deleted) {
        remember(file);
        const dv = colocatedDeletionFile(file);
        if (dv) {
          remember(dv);
        }
      }
    }
  }
  return files;
}

function compareFile(
  a: ContentFileDescriptor,
  b: ContentFileDescriptor,
): number {
  if (a.path !== b.path) {
    return a.path < b.path ? -1 : 1;
  }
  const left = a.contentOffset ?? 0n;
  const right = b.contentOffset ?? 0n;
  if (left !== right) {
    return left < right ? -1 : 1;
  }
  const size = (a.contentSize ?? 0n) - (b.contentSize ?? 0n);
  if (size === 0n) {
    return 0;
  }
  if (size < 0n) {
    return -1;
  }
  return 1;
}

function columnFileKeys(file: ContentFileDescriptor): string[] {
  return (file.columnFiles ?? [])
    .map((column) =>
      JSON.stringify([
        column.location,
        column.fileFormat,
        column.fileSize.toString(),
        [...column.fieldIds].sort((a, b) => a - b),
        column.keyMetadata &&
          Buffer.from(column.keyMetadata).toString('base64'),
      ]),
    )
    .sort();
}

function contentModified(
  before: ContentFileDescriptor,
  after: ContentFileDescriptor,
): boolean {
  if (!isDeepStrictEqual(before.deletionVector, after.deletionVector)) {
    return true;
  }
  return (
    Boolean(before.columnFiles?.length || after.columnFiles?.length) &&
    !isDeepStrictEqual(columnFileKeys(before), columnFileKeys(after))
  );
}

/**
 * Returns the file-level difference between two retained snapshots, including
 * across branches.
 */
export async function diffSnapshotFiles(
  io: FileIO,
  table: TableMetadata,
  fromSnapshotId: LongLike,
  toSnapshotId: LongLike,
  { encryption, signal }: SnapshotFileDiffOptions = {},
): Promise<SnapshotFileDiff> {
  signal?.throwIfAborted();
  const from = selectSnapshot(table, { snapshotId: fromSnapshotId });
  const to = selectSnapshot(table, { snapshotId: toSnapshotId });
  const result: SnapshotFileDiff = {
    fromSnapshotId: from['snapshot-id'],
    toSnapshotId: to['snapshot-id'],
    addedDataFiles: [],
    removedDataFiles: [],
    modifiedDataFiles: [],
    addedDeleteFiles: [],
    removedDeleteFiles: [],
  };
  if (from === to) {
    return result;
  }

  io = withReadSignal(io, signal);
  if (hasLegacySpecs(table)) {
    table = await recoverLegacySpecs(io, table, { snapshots: [from, to] });
  }
  const [before, after] = await Promise.all([
    manifestSources(io, table, from, encryption),
    manifestSources(io, table, to, encryption),
  ]);
  const removed = await exclusiveFiles(
    io,
    table,
    from,
    before,
    new Set(after.map(sourceKey)),
    signal,
  );
  const added = await exclusiveFiles(
    io,
    table,
    to,
    after,
    new Set(before.map(sourceKey)),
    signal,
  );
  for (const [key, file] of removed) {
    const match = added.get(key);
    if (!match) {
      (file.content === FileContent.Data
        ? result.removedDataFiles
        : result.removedDeleteFiles
      ).push(file);
    } else {
      if (file.content !== match.content) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Content file ${file.path} changed content type between snapshots`,
        );
      }
      if (file.content === FileContent.Data && contentModified(file, match)) {
        result.modifiedDataFiles.push({ before: file, after: match });
      }
      added.delete(key);
    }
  }
  for (const file of added.values()) {
    (file.content === FileContent.Data
      ? result.addedDataFiles
      : result.addedDeleteFiles
    ).push(file);
  }
  for (const files of [
    result.addedDataFiles,
    result.addedDeleteFiles,
    result.removedDataFiles,
    result.removedDeleteFiles,
  ]) {
    files.sort(compareFile);
  }
  result.modifiedDataFiles.sort((a, b) => compareFile(a.before, b.before));
  return result;
}
