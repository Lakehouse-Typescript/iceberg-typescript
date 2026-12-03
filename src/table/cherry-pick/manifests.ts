import { IcebergError } from '../../errors.js';
import type { FileIO } from '../../io/files/file-io.js';
import { loadManifest, manifestKey } from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  LoadedManifest,
  ManifestFile,
} from '../../manifests/index.js';
import { partitionSpecKey, partitionSpecsById } from '../../metadata/index.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import { partitionKey } from '../../values/index.js';
import type { CherryPickOptions } from './index.js';

export function changedIn(
  snapshot: Snapshot,
  manifest: ManifestFile,
): boolean {
  return snapshot['root-manifest'] !== undefined ||
    manifest.snapshotId === snapshot['snapshot-id'];
}

export function cherryPickManifests(
  io: FileIO,
  table: TableMetadata,
  options: CherryPickOptions,
) {
  const specs = partitionSpecsById(table);
  const specKeys = new Map(
    Array.from(specs, ([id, spec]) => [id, partitionSpecKey(spec.fields)]),
  );
  const partitionIdentity = (specId: number, file: ContentFileDescriptor) =>
    JSON.stringify([specKeys.get(specId), partitionKey(file.partition)]);
  const cache = new Map<string, LoadedManifest>();
  const content = async (manifest: ManifestFile): Promise<LoadedManifest> => {
    const key = JSON.stringify([
      manifestKey(manifest),
      manifest.partitionSpecId,
      String(manifest.snapshotId),
      String(manifest.sequenceNumber),
      String(manifest.firstRowId),
    ]);
    let rows = cache.get(key);
    if (!rows) {
      const spec = specs.get(manifest.partitionSpecId);
      if (!spec) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing partition spec ${manifest.partitionSpecId}`,
        );
      }
      rows = await loadManifest(io, manifest, spec, table);
      cache.set(key, rows);
    }
    return rows;
  };
  const list = (snapshot: Snapshot) =>
    loadSnapshotManifests(io, snapshot, table, options.encryption);
  return { specs, list, content, partitionIdentity };
}

export type CherryPickManifests = ReturnType<typeof cherryPickManifests>;
