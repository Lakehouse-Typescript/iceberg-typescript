import { decodeInternalAvro } from '../../../avro/container/index.js';
import {
  avroFieldReader, avroRecordFieldIndex,
} from '../../../avro/records/schema.js';
import type { EncryptionOptions } from '../../../encryption/index.js';
import type { FileIO } from '../../../io/files/file-io.js';
import type { ManifestFile } from '../../../manifests/index.js';
import {
  loadSnapshotManifests,
} from '../../../manifests/snapshot-manifests.js';
import { readManifestBytes } from '../../../manifests/read-manifest.js';
import { EntryStatus, manifestField } from '../../../manifests/wire.js';
import { legacyAbsoluteMetadataPath, legacyPathPrefix }
  from '../../../metadata/location.js';
import { snapshotsById } from '../../../metadata/snapshot/index.js';
import type { Snapshot, TableMetadata } from '../../../metadata/types.js';
import { asLong } from '../../../metadata/schema/values.js';

function inlinePaths(snapshot: Snapshot): readonly string[] | undefined {
  if (
    snapshot['manifest-list'] === undefined &&
    snapshot['root-manifest'] === undefined
  ) {
    return snapshot.manifests;
  }
}

async function entryOrigin(
  io: FileIO,
  manifest: ManifestFile,
): Promise<bigint | undefined> {
  const { schema, records } = decodeInternalAvro(
    await readManifestBytes(io, manifest),
  );
  const fields = avroRecordFieldIndex(schema);
  let origin: bigint | undefined;
  for (const record of records) {
    const get = avroFieldReader(record, fields);
    const status = get(manifestField.status);
    if (status !== EntryStatus.Added && status !== EntryStatus.Deleted) {
      continue;
    }
    const raw = get(manifestField.snapshotId);
    if (raw == null || raw === -1n) {
      continue;
    }
    const id = asLong(raw, 'entry snapshot ID');
    if (origin !== undefined && id !== origin) {
      return;
    }
    origin = id;
  }
  return origin;
}

/** Finds the start of each retained inline manifest's run on this branch. */
export async function preserveInlineManifestOrigins<T extends ManifestFile>(
  io: FileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  manifests: T[],
  encryption: EncryptionOptions | undefined,
): Promise<T[]> {
  const paths = parent && inlinePaths(parent);
  if (!parent || !paths?.length) {
    return manifests;
  }
  const canonical = table['format-version'] === 4
    ? (path: string) =>
        legacyAbsoluteMetadataPath(path, legacyPathPrefix(table.location))
    : (path: string) => path;
  const pathsInParent = new Set(paths.map(canonical));
  const pending = new Map(manifests
    .filter((manifest) => pathsInParent.has(manifest.path))
    .map((manifest) => [manifest.path, manifest]));
  const origins = new Map<string, bigint>();
  const snapshots = snapshotsById(table);
  let previous = parent['parent-snapshot-id'];
  while (previous !== undefined && pending.size) {
    const ancestor = snapshots.get(previous);
    if (!ancestor) {
      // Expiration can remove the first snapshot that listed a manifest.
      for (const [path, manifest] of pending) {
        const origin = await entryOrigin(io, manifest);
        if (origin !== undefined) {
          origins.set(path, origin);
        }
      }
      break;
    }
    const inline = inlinePaths(ancestor);
    if (!inline) {
      for (const manifest of await loadSnapshotManifests(
        io, ancestor, table, encryption,
      )) {
        if (pending.has(manifest.path)) {
          origins.set(manifest.path, manifest.snapshotId);
        }
      }
      break;
    }
    const pathsInAncestor = new Set(inline.map(canonical));
    for (const path of pending.keys()) {
      if (pathsInAncestor.has(path)) {
        origins.set(path, previous);
      } else {
        pending.delete(path);
      }
    }
    previous = ancestor['parent-snapshot-id'];
  }
  return origins.size ? manifests.map((manifest) => {
    const snapshotId = origins.get(manifest.path);
    return snapshotId === undefined ? manifest : { ...manifest, snapshotId };
  }) : manifests;
}
