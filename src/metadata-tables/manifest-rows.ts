import { ManifestContent } from '../manifests/wire.js';
import type { FileIO } from '../io/files/file-io.js';
import type {
  ContentFileDescriptor, ManifestEntry, ManifestReadDescriptor,
} from '../manifests/index.js';
import { IcebergError } from '../errors.js';
import { readVector, readPositionDeletes } from '../scan/deletes.js';
import {
  positionDeleteCacheEntries, readPositionDeleteEntries,
} from '../scan/delete-files/positions.js';
import type { PartitionSpec, Snapshot, TableMetadata }
  from '../metadata/index.js';
import { partitionSpecsById } from '../metadata/index.js';
import {
  FileContent,
  readManifest,
  manifestKey,
  loadManifest,
  EntryStatus,
  colocatedDeletionFile,
} from '../manifests/index.js';
import type { ManifestRead } from '../manifests/read-batches.js';
import {
  inlineManifestFile,
  loadSnapshotManifests,
} from '../manifests/snapshot-manifests.js';
import { readManifestBatches } from '../manifests/read-batches.js';
import type {
  MetadataScanOptions,
  MetadataPositionDeleteRow,
  MetadataTableType,
  MetadataRow,
} from './types.js';
import {
  manifestRow,
  readableMetricsReader,
  entryRow,
  readableFileRow,
} from './file-rows.js';

async function* positionRows(
  io: FileIO,
  file: ContentFileDescriptor,
  specId: number,
  options: MetadataScanOptions,
): AsyncGenerator<MetadataPositionDeleteRow, void, unknown> {
  const common = {
    delete_file_path: file.path,
    spec_id: specId,
    partition: file.partition,
    content_offset: file.contentOffset ?? null,
    content_size_in_bytes: file.contentSize ?? null,
  };
  let positions: Iterable<
    readonly [string, Iterable<bigint, unknown, unknown>],
    unknown,
    unknown
  >;
  if (file.format === 'PUFFIN') {
    if (!file.referencedDataFile) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Deletion vector ${file.path} is missing its data file`,
      );
    }
    positions = [
      [file.referencedDataFile, (await readVector(io, file)).positions()],
    ];
  } else if (file.recordCount <= positionDeleteCacheEntries) {
    positions = await readPositionDeletes(
      io,
      file,
      options.encryption,
      options.orc,
    );
  } else {
    let previousPath: string | undefined;
    let previousPosition: bigint | undefined;
    for await (const [filePath, pos] of readPositionDeleteEntries(
      io, file, options.encryption, options.orc, { signal: options.signal },
    )) {
      if (filePath !== previousPath || pos !== previousPosition) {
        yield { ...common, file_path: filePath, pos };
      }
      previousPath = filePath;
      previousPosition = pos;
    }
    return;
  }
  for (const [filePath, values] of positions) {
    for (const pos of values) {
      options.signal?.throwIfAborted();
      yield { ...common, file_path: filePath, pos };
    }
  }
}

type ManifestTableType = Exclude<
  MetadataTableType,
  'snapshots' | 'history' | 'refs' | 'metadata_log_entries' | 'partitions'
>;

export async function* manifestRows(
  io: FileIO,
  table: TableMetadata,
  snapshots: readonly Snapshot[],
  type: ManifestTableType,
  options: MetadataScanOptions,
): AsyncGenerator<MetadataRow, void, unknown> {
  const specs = partitionSpecsById(table);
  const selection = manifestSelection(type);
  const { content, entries, manifestOnly } = selection;
  const metrics = readableMetricsReader(table, options);
  for (const snapshot of snapshots) {
    const reads = await planManifestReads(
      io, table, snapshot, options, specs, selection,
    );
    for await (const { manifest, rows } of readManifestBatches(io, reads)) {
      options.signal?.throwIfAborted();
      if (manifestOnly) {
        const row = manifestRow(manifest);
        yield type === 'all_manifests'
          ? { ...row, reference_snapshot_id: snapshot['snapshot-id'] }
          : row;
        continue;
      }
      if (!rows) {
        continue;
      }
      const metricsFor = (file: ContentFileDescriptor) =>
        metrics(snapshot, file);
      for (const entry of rows) {
        options.signal?.throwIfAborted();
        const { file } = entry;
        if (entries) {
          yield entryRow(entry, manifest.partitionSpecId, metricsFor);
          continue;
        }
        if (entry.status === EntryStatus.Deleted) {
          continue;
        }
        if (type === 'position_deletes') {
          const deletion = colocatedDeletionFile(file) ??
            (file.content === FileContent.PositionDeletes ? file : undefined);
          yield* (deletion
            ? positionRows(io, deletion, manifest.partitionSpecId, options)
            : []);
          continue;
        }
        if (content === undefined || content === manifest.content) {
          yield readableFileRow(file, manifest.partitionSpecId, metricsFor);
        }
        const dv = content === ManifestContent.Data
          ? undefined
          : colocatedDeletionFile(file);
        if (dv) {
          yield readableFileRow(dv, manifest.partitionSpecId, metricsFor);
        }
      }
    }
  }
}

function manifestSelection(type: ManifestTableType) {
  const seen = new Set<string>();
  const entries = type === 'entries' || type === 'all_entries';
  const manifestOnly = type === 'manifests' || type === 'all_manifests';
  let content: ManifestContent | undefined;
  if (type === 'data_files' || type === 'all_data_files') {
    content = ManifestContent.Data;
  } else if (
    type === 'delete_files' ||
    type === 'all_delete_files' ||
    type === 'position_deletes'
  ) {
    content = ManifestContent.Deletes;
  } else {
    content = undefined;
  }
  const includes = (
    path: string,
    actualContent: ManifestContent,
    colocated = false,
  ): boolean => {
    if (type === 'all_manifests') {
      return true;
    }
    if (
      seen.has(path) ||
      (content !== undefined &&
        actualContent !== content &&
        !(content === ManifestContent.Deletes && colocated))
    ) {
      return false;
    }
    seen.add(path);
    return true;
  };
  return { entries, manifestOnly, content, includes };
}

type ManifestSelection = ReturnType<typeof manifestSelection>;

interface ManifestRows {
  manifest: ManifestReadDescriptor;
  rows?: Iterable<ManifestEntry, void, unknown>;
}

function manifestSpec(
  specs: ReadonlyMap<number, PartitionSpec>,
  specId: number,
): PartitionSpec {
  const spec = specs.get(specId);
  if (!spec) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Unknown manifest partition spec ${specId}`,
    );
  }
  return spec;
}

async function planManifestReads(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  options: MetadataScanOptions,
  specs: ReadonlyMap<number, PartitionSpec>,
  { manifestOnly, entries, includes }: ManifestSelection,
): Promise<ManifestRead<ManifestRows>[]> {
  const reads: ManifestRead<ManifestRows>[] = [];
  if (
    !snapshot['root-manifest'] &&
    !snapshot['manifest-list'] &&
    snapshot['key-id'] === undefined
  ) {
    for (const path of snapshot.manifests ?? []) {
      if (!includes(path, ManifestContent.Data)) {
        continue;
      }
      reads.push({
        length: 0n,
        async read(scoped) {
          const bytes = await scoped.read(path);
          const manifest = inlineManifestFile(
            path,
            bytes,
            snapshot['snapshot-id'],
            table,
            table['format-version'] === 4,
          );
          return manifestOnly
            ? { manifest }
            : {
                manifest,
                rows: readManifest(
                  bytes,
                  manifest,
                  manifestSpec(specs, manifest.partitionSpecId),
                ),
              };
        },
      });
    }
  } else {
    for (const manifest of await loadSnapshotManifests(
      io,
      snapshot,
      table,
      options.encryption,
    )) {
      if (
        !includes(
          manifestKey(manifest),
          manifest.content,
          manifest.decoded?.entries.some(
            ({ file }) => file.deletionVector !== undefined,
          ),
        )
      ) {
        continue;
      }
      if (manifestOnly) {
        reads.push({ length: 0n, cached: { manifest } });
      } else if (
        entries ||
        manifest.addedFilesCount !== 0 ||
        manifest.existingFilesCount !== 0
      ) {
        reads.push({
          length: manifest.length,
          async read(scoped) {
            const spec = manifestSpec(specs, manifest.partitionSpecId);
            return {
              manifest,
              rows: (await loadManifest(scoped, manifest, spec)).entries,
            };
          },
        });
      }
    }
  }
  return reads;
}

