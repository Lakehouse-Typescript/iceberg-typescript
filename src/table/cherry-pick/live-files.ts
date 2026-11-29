import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import {
  colocatedDeletionFile, EntryStatus,
} from '../../manifests/index.js';
import type {
  ContentFileDescriptor, LoadedManifest, ManifestEntry, ManifestFile,
} from '../../manifests/index.js';
import type { Snapshot } from '../../metadata/index.js';
import { fileIdentity } from '../../write/index.js';
import type { ReplayChanges } from './changes.js';
import { changedIn, type CherryPickManifests } from './manifests.js';

function entryVersion(entry: ManifestEntry): string {
  return JSON.stringify([
    fileIdentity(entry.file),
    entry.dataSequenceNumber?.toString(),
    entry.fileSequenceNumber?.toString(),
  ]);
}

async function assertSnapshotPartitions(
  manifests: CherryPickManifests,
  snapshot: Snapshot,
  partitions: ReadonlySet<string>,
): Promise<void> {
  const snapshotId = snapshot['snapshot-id'];
  const changed = (await manifests.list(snapshot))
    .filter((manifest) => changedIn(snapshot, manifest));
  for (const manifest of changed) {
    if (
      manifest.content !== ManifestContent.Data ||
      manifest.addedFilesCount === 0
    ) {
      continue;
    }
    for (const entry of (await manifests.content(manifest)).entries) {
      if (
        entry.status === EntryStatus.Added &&
        entry.snapshotId === snapshotId &&
        partitions.has(
          manifests.partitionIdentity(manifest.partitionSpecId, entry.file),
        )
      ) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'Cannot cherry-pick a changed partition',
        );
      }
    }
  }
}

export async function assertUnchangedPartitions(
  manifests: CherryPickManifests,
  intervening: readonly Snapshot[],
  partitions: ReadonlySet<string>,
): Promise<void> {
  for (const snapshot of intervening) {
    await assertSnapshotPartitions(manifests, snapshot, partitions);
  }
}

export async function validateLiveFiles(
  manifests: CherryPickManifests,
  prior: readonly ManifestFile[],
  { added, removed }: ReplayChanges,
) {
  const loaded = new Map<string, LoadedManifest>();
  const pendingRemovals = new Map(removed);
  const retiredVectors: ContentFileDescriptor[] = [];
  for (const manifest of prior) {
    if (
      manifest.content !== ManifestContent.Data ||
      !mayHaveAddedOrExistingFiles(manifest)
    ) {
      continue;
    }
    const manifestContent = await manifests.content(manifest);
    loaded.set(manifest.path, manifestContent);
    for (const entry of manifestContent.entries) {
      if (entry.status === EntryStatus.Deleted) {
        continue;
      }
      const identity = fileIdentity(entry.file);
      const pending = pendingRemovals.get(identity);
      if (pending && entryVersion(entry) === entryVersion(pending)) {
        pendingRemovals.delete(identity);
        const vector = colocatedDeletionFile(entry.file);
        if (vector) {
          retiredVectors.push(vector);
        }
      } else if (added.has(entry.file.path)) {
        throw new IcebergError(
          'INVALID_OPERATION',
          `Data file ${entry.file.path} is already live on main`,
        );
      }
    }
  }
  const pending = pendingRemovals.values().next();
  if (!pending.done) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Missing required file to delete ${pending.value.file.path}`,
    );
  }
  return {
    loaded,
    removedFiles: [
      ...Array.from(removed.values(), (entry) => entry.file),
      ...retiredVectors,
    ],
  };
}

export async function retirePuffinVectors(
  manifests: CherryPickManifests,
  prior: readonly ManifestFile[],
  loaded: Map<string, LoadedManifest>,
  removedFiles: ContentFileDescriptor[],
): Promise<void> {
  const targets = new Set(removedFiles.map((file) => file.path));
  for (const manifest of prior) {
    if (
      manifest.content === ManifestContent.Data ||
      !mayHaveAddedOrExistingFiles(manifest)
    ) {
      continue;
    }
    const manifestContent = await manifests.content(manifest);
    for (const { file, status } of manifestContent.entries) {
      if (
        status === EntryStatus.Deleted ||
        file.format !== 'PUFFIN' ||
        !targets.has(file.referencedDataFile)
      ) {
        continue;
      }
      loaded.set(manifest.path, manifestContent);
      removedFiles.push(file);
    }
  }
}
