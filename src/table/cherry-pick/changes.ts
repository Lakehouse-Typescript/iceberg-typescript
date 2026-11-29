import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import {
  EntryStatus, FileContent, historicalPartitionLayoutKey, manifestKey,
} from '../../manifests/index.js';
import type {
  ContentFileDescriptor, LoadedManifest, ManifestEntry, ManifestFile,
} from '../../manifests/index.js';
import type { PartitionSpec, Snapshot } from '../../metadata/index.js';
import { fileIdentity, type ContentGroup } from '../../write/index.js';
import { changedIn, type CherryPickManifests } from './manifests.js';

export interface ReplayChanges {
  added: Map<string, ContentFileDescriptor>;
  removed: Map<string, ManifestEntry>;
  groups: Map<string, ContentGroup>;
  partitions: Set<string>;
}

function addReplayFile(
  { added, groups, partitions }: ReplayChanges,
  manifests: CherryPickManifests,
  spec: PartitionSpec,
  { historicalLayout }: LoadedManifest,
  layoutKey: string,
  entry: ManifestEntry,
) {
  if (entry.file.content !== FileContent.Data) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Cherry-pick replay requires data files as additions',
    );
  }
  const file = { ...entry.file, firstRowId: null };
  if (added.has(file.path)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Duplicate added data file ${file.path}`,
    );
  }
  const specId = spec['spec-id'];
  added.set(file.path, file);
  partitions.add(manifests.partitionIdentity(specId, file));
  const { dataSequenceNumber: sequenceNumber, fileSequenceNumber } = entry;
  // An older data sequence keeps deletes applicable to backdated rows.
  const dataSequenceNumber =
    sequenceNumber !== null &&
    fileSequenceNumber !== null &&
    sequenceNumber < fileSequenceNumber
      ? sequenceNumber
      : undefined;
  const key = JSON.stringify([
    specId, layoutKey, dataSequenceNumber?.toString(),
  ]);
  const group = groups.get(key) ?? {
    content: ManifestContent.Data,
    spec,
    files: [],
    ...(historicalLayout && { historicalLayout }),
    ...(dataSequenceNumber !== undefined && { dataSequenceNumber }),
  };
  group.files.push(file);
  groups.set(key, group);
}

export async function collectReplayChanges(
  manifests: CherryPickManifests,
  source: Snapshot,
  sourceManifests: readonly ManifestFile[],
  overwrite: boolean,
): Promise<ReplayChanges> {
  const snapshotId = source['snapshot-id'];
  const changes: ReplayChanges = {
    added: new Map<string, ContentFileDescriptor>(),
    removed: new Map<string, ManifestEntry>(),
    groups: new Map<string, ContentGroup>(),
    partitions: new Set<string>(),
  };
  for (const manifest of sourceManifests) {
    if (
      !changedIn(source, manifest) ||
      (manifest.addedFilesCount === 0 && manifest.deletedFilesCount === 0)
    ) {
      continue;
    }
    const spec = manifests.specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown partition spec ${manifest.partitionSpecId}`,
      );
    }
    const loaded = await manifests.content(manifest);
    const layoutKey = historicalPartitionLayoutKey(loaded.historicalLayout);
    for (const entry of loaded.entries) {
      if (
        entry.snapshotId !== snapshotId ||
        entry.status === EntryStatus.Existing
      ) {
        continue;
      }
      if (entry.status === EntryStatus.Added) {
        addReplayFile(changes, manifests, spec, loaded, layoutKey, entry);
      } else if (overwrite && entry.file.content === FileContent.Data) {
        changes.removed.set(fileIdentity(entry.file), entry);
      }
    }
  }
  if (!changes.added.size) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `No data files were added by snapshot ${snapshotId}`,
    );
  }
  return changes;
}

export async function collectV4Removals(
  manifests: CherryPickManifests,
  sourceManifests: readonly ManifestFile[],
  base: Snapshot,
  { removed, partitions }: ReplayChanges,
) {
  // v4 leaf deletion vectors hide removed entries from the live reader.
  const baseManifests = await manifests.list(base);
  const sourceKeys = new Set(sourceManifests.map(manifestKey));
  const baseKeys = new Set(baseManifests.map(manifestKey));
  const retained = new Set<string>();
  for (const manifest of sourceManifests) {
    if (
      manifest.content !== ManifestContent.Data ||
      baseKeys.has(manifestKey(manifest))
    ) {
      continue;
    }
    for (const entry of (await manifests.content(manifest)).entries) {
      if (entry.status !== EntryStatus.Deleted) {
        retained.add(fileIdentity(entry.file));
      }
    }
  }
  for (const manifest of baseManifests) {
    if (
      manifest.content !== ManifestContent.Data ||
      sourceKeys.has(manifestKey(manifest))
    ) {
      continue;
    }
    for (const entry of (await manifests.content(manifest)).entries) {
      const identity = fileIdentity(entry.file);
      if (entry.status === EntryStatus.Deleted || retained.has(identity)) {
        continue;
      }
      removed.set(identity, entry);
      partitions.add(
        manifests.partitionIdentity(manifest.partitionSpecId, entry.file),
      );
    }
  }
}
