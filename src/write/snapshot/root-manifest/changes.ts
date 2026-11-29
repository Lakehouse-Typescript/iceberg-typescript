import { ManifestContent, trackingStatus } from '../../../manifests/wire.js';
import { IcebergError } from '../../../errors.js';
import { colocatedDeletionFile } from '../../../manifests/index.js';
import type {
  ContentFileDescriptor,
  ManifestEntry,
} from '../../../manifests/index.js';
import type { Field, PartitionSpec } from '../../../metadata/index.js';
import { retainedMetadataPath } from '../../../metadata/location.js';
import type { SnapshotContent } from '../prepare.js';
import type { V4SnapshotManifestOptions } from '../root-manifest.js';
import { v4VectorDataLocations } from '../../../manifests/v4/types.js';
import type { V4TrackedDataFile } from '../../../manifests/v4/types.js';
import { fileIdentity } from '../../index.js';
import type { V4ManifestStager } from './stager.js';
import { dataTracking, trackedVector } from './tracking.js';

export function collectManifestChanges(content: SnapshotContent) {
  const removed = new Set(content.removed.map(fileIdentity));
  const vectors = new Map<string, ContentFileDescriptor>();
  const updates = content.columnUpdates && new Map(content.columnUpdates);
  for (const group of content.groups) {
    if (group.content !== ManifestContent.Deletes) {
      continue;
    }
    for (const file of group.files) {
      if (!file.referencedDataFile || vectors.has(file.referencedDataFile)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Invalid v4 deletion vector target',
        );
      }
      vectors.set(file.referencedDataFile, file);
    }
  }
  const rewriteFiles = new Map<string, ContentFileDescriptor>();
  for (const group of content.rewrite?.groups ?? []) {
    if (group.content !== ManifestContent.Data) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'A v4 commit cannot rewrite inherited delete manifests',
      );
    }
    for (const { file } of group.entries) {
      rewriteFiles.set(file.path, file);
    }
  }
  const columnVectors: {
    added: ContentFileDescriptor[];
    removed: ContentFileDescriptor[];
  } = { added: [], removed: [] };
  return { removed, vectors, updates, rewriteFiles, columnVectors };
}

export type ManifestChanges = ReturnType<typeof collectManifestChanges>;

export function trackChangedFiles(
  { table, snapshotId }: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  { removed, vectors, updates, columnVectors }: ManifestChanges,
) {
  const seen = new Set<string>();

  return (
    entry: ManifestEntry,
    raw: V4TrackedDataFile,
    spec: PartitionSpec,
    fields: readonly Field[],
  ): 'delete' | 'replace' | undefined => {
    const target = entry.file.path;
    if (seen.has(target)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Duplicate live data file ${target}`,
      );
    }
    seen.add(target);
    const vector = vectors.get(target);
    const updated = updates?.get(target);
    if (removed.has(fileIdentity(entry.file))) {
      if (vector || updated) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Cannot modify and delete the same data file ${target}`,
        );
      }
      return 'delete';
    }
    if (updated) {
      if (
        vector ||
        updated.path !== target ||
        updated.recordCount !== entry.file.recordCount ||
        !updated.columnFiles?.length
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid column update for ${target}`,
        );
      }
      const partitionIds = new Set(
        spec.fields.map((field) => field['field-id']),
      );
      stager.modified(
        updated,
        entry,
        spec,
        fields.filter((field) => partitionIds.has(field.id)),
      );
      const addedVector = colocatedDeletionFile(updated);
      const removedVector = colocatedDeletionFile(entry.file);
      if (addedVector) {
        columnVectors.added.push(addedVector);
      }
      if (removedVector) {
        columnVectors.removed.push(removedVector);
      }
      updates?.delete(target);
      return 'replace';
    }
    if (vector) {
      vectors.delete(target);
      stager.direct(
        {
          ...raw,
          location:
            v4VectorDataLocations.get(vector) ??
            retainedMetadataPath(table.location, target),
          tracking: {
            ...dataTracking(entry),
            status: trackingStatus.Modified,
            modifiedSnapshotId: snapshotId,
          },
          deletionVector: trackedVector(vector, table),
          tightStats: false,
        },
        fields,
      );
      return 'replace';
    }
  };
}

export type FileChange = ReturnType<typeof trackChangedFiles>;
