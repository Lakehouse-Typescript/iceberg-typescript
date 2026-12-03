import { mayHaveAddedOrExistingFiles } from '../manifests/model.js';
import { ManifestContent } from '../manifests/wire.js';
import { IcebergError } from '../errors.js';
import type { EncryptionOptions } from '../encryption/index.js';
import type { FileIO } from '../io/files/file-io.js';
import {
  colocatedDeletionFile,
  EntryStatus,
  FileContent,
  loadManifest,
} from '../manifests/index.js';
import type { HistoricalPartitionLayout } from '../manifests/index.js';
import { partitionSpecsById } from '../metadata/index.js';
import type { Schema, Snapshot, TableMetadata } from '../metadata/index.js';
import {
  loadSnapshotManifests,
} from '../manifests/snapshot-manifests.js';
import { toPlannedFile } from '../scan/planning/planned-file.js';
import type { FileScanTask, PlannedFile } from '../scan/planning/index.js';
import { partitionKey } from '../values/index.js';

export function partition({ specId, file }: PlannedFile): string {
  return `${specId}:${partitionKey(file.partition)}`;
}

export type LiveData = Map<string, { task: FileScanTask; partition: string }>;

function indexDataFile(
  data: LiveData,
  vectors: PlannedFile[],
  layouts: Map<string, HistoricalPartitionLayout>,
  live: PlannedFile,
  historicalLayout: HistoricalPartitionLayout | undefined,
): void {
  const { file } = live;
  if (data.has(file.path)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Duplicate live data file ${file.path}`,
    );
  }
  if (historicalLayout) {
    layouts.set(file.path, historicalLayout);
  }
  data.set(file.path, {
    task: { ...live, deletes: [] },
    partition: partition(live),
  });
  const colocated = colocatedDeletionFile(file);
  if (colocated) {
    vectors.push({ ...live, file: colocated });
  }
}

export async function readRewriteInputs(
  read: FileIO,
  table: TableMetadata,
  snapshot: Snapshot | undefined,
  encryption: EncryptionOptions | undefined,
  selected?: Set<string>,
) {
  const version = table['format-version'];
  const specs = partitionSpecsById(table);
  const data: LiveData = new Map();
  const deletes: PlannedFile[] = [];
  const legacy: PlannedFile[] = [];
  const vectors: PlannedFile[] = [];
  const seenDeletes = new Set<string>();
  const layouts = new Map<string, HistoricalPartitionLayout>();
  const payloadSchemas = new Map<string, Schema>();
  for (const manifest of snapshot
    ? await loadSnapshotManifests(read, snapshot, table, encryption)
    : []) {
    if (!mayHaveAddedOrExistingFiles(manifest)) {
      continue;
    }
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing partition spec ${manifest.partitionSpecId}`,
      );
    }
    const loaded = await loadManifest(
      read,
      manifest,
      spec,
      table,
      version === 2 && manifest.content === ManifestContent.Deletes,
    );
    const historicalLayout =
      manifest.content === ManifestContent.Data
        ? loaded.historicalLayout
        : undefined;
    for (const entry of loaded.entries) {
      if (
        entry.status === EntryStatus.Deleted ||
        entry.file.content === FileContent.EqualityDeletes
      ) {
        continue;
      }
      const { file } = entry;
      const live = toPlannedFile(entry, manifest.partitionSpecId);
      if (file.content === FileContent.Data) {
        indexDataFile(data, vectors, layouts, live, historicalLayout);
        continue;
      }
      if (file.format === 'PUFFIN') {
        if (version === 2) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Iceberg v2 position delete files cannot contain deletion ' +
              'vectors',
          );
        }
        vectors.push(live);
        continue;
      }
      if (seenDeletes.has(file.path)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Duplicate live position delete file ${file.path}`,
        );
      }
      seenDeletes.add(file.path);
      if (loaded.embeddedSchema) {
        payloadSchemas.set(file.path, loaded.embeddedSchema);
      }
      if (version >= 3) {
        legacy.push(live);
      }
      if (!selected || selected.delete(file.path)) {
        deletes.push(live);
      }
    }
  }
  if (selected?.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `No live position delete file ${selected.values().next().value}`,
    );
  }
  return { data, deletes, legacy, vectors, layouts, payloadSchemas };
}
