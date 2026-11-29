import {
  TrackedContent, trackingStatus, type TrackingStatus,
} from '../../../manifests/wire.js';
import { IcebergError } from '../../../errors.js';
import { checkDataFileRowCount } from '../../../io/check-data-file-count.js';
import {
  EntryStatus,
  FileContent,
  partitionTypes,
} from '../../../manifests/index.js';
import type { ManifestEntry } from '../../../manifests/index.js';
import { asLong } from '../../../metadata/index.js';
import type { Field, PartitionSpec } from '../../../metadata/index.js';
import {
  decodeMumblingBitmap, encodeMumblingBitmap,
} from '../../../deletes/mumbling-bitmap.js';
import {
  loadSnapshotManifests,
} from '../../../manifests/snapshot-manifests.js';
import { preserveInlineManifestOrigins } from '../manifests/inline-origins.js';
import type { V4SnapshotManifestOptions } from '../root-manifest.js';
import {
  liveTracking, loadV4LegacyManifest, readV4Leaf, readV4Root, v4DataEntry,
  v4DataSpec,
} from '../../../manifests/v4/read-tree.js';
import type {
  V4TrackedDataFile, V4TrackedFile, V4TrackedManifestFile,
} from '../../../manifests/v4/types.js';
import { fileIdentity, schemaForPartitionSpec } from '../../index.js';
import { trackChangedFiles, type FileChange, type ManifestChanges }
  from './changes.js';
import type { V4ManifestStager } from './stager.js';
import {
  dataTracking, partitionFields, partitionFieldsForWrite, retainedTracking,
} from './tracking.js';

function applyInlineEntry(
  { table, snapshotId }: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  rewriteFiles: ManifestChanges['rewriteFiles'],
  file: V4TrackedDataFile,
  physicalFields: readonly Field[],
  schemaId: number | undefined,
  change: FileChange,
): void {
  const spec = v4DataSpec(table, file);
  const entry = v4DataEntry(
    table,
    file,
    spec,
    undefined,
    file.tracking.firstRowId,
    schemaId,
  );
  const partitionIds = new Set(spec.fields.map((field) => field['field-id']));
  const fields = partitionFieldsForWrite(
    table,
    spec,
    physicalFields.filter((field) =>
      partitionIds.has(field.id) && file.partition?.has(field.id),
    ),
  );
  const tracked = stager.trackedData(
    entry.file,
    spec,
    file.tracking,
    fields,
  );
  const operation = change(entry, tracked, spec, fields);
  let status: TrackingStatus;
  if (operation === 'delete') {
    status = trackingStatus.Deleted;
  } else if (operation === 'replace') {
    status = trackingStatus.Replaced;
  } else {
    status = trackingStatus.Existing;
  }
  if (!rewriteFiles.has(entry.file.path)) {
    stager.direct(
      {
        ...tracked,
        tightStats: file.tightStats,
        tracking: {
          ...file.tracking,
          status,
          ...(status !== trackingStatus.Existing && { snapshotId }),
        },
      },
      fields,
    );
  }
}

async function visitManifestEntries(
  { io, table }: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  file: V4TrackedFile,
  formatVersion: number,
  visit: (
    entry: ManifestEntry, spec: PartitionSpec, index: number,
    fields: readonly Field[],
  ) => void,
): Promise<void> {
  if (formatVersion === 0) {
    const { descriptor, loaded } = await loadV4LegacyManifest(
      io,
      table,
      file,
    );
    const spec = stager.spec(descriptor.partitionSpecId);
    const fields =
      file.contentType === TrackedContent.DataManifest
        ? partitionFields(
            spec,
            loaded.historicalLayout?.types ??
              partitionTypes(schemaForPartitionSpec(table, spec), spec),
          )
        : [];
    const outputFields = file.contentType === TrackedContent.DataManifest
      ? partitionFieldsForWrite(table, spec, fields) : fields;
    loaded.entries.forEach((entry, index) =>
      visit(entry, spec, index, outputFields),
    );
  } else {
    const leaf = await readV4Leaf(io, table, file);
    let firstRowId = file.tracking.firstRowId;
    for (const [index, raw] of leaf.files.entries()) {
      const spec = v4DataSpec(table, raw, file.specId);
      const entry = v4DataEntry(
        table,
        raw,
        spec,
        file,
        raw.tracking.firstRowId ?? firstRowId,
        leaf.schemaId,
      );
      if (raw.tracking.firstRowId === undefined && firstRowId !== undefined) {
        firstRowId = asLong(
          firstRowId + raw.recordCount,
          'next inherited row ID',
        );
      }
      const ids = new Set(spec.fields.map((field) => field['field-id']));
      visit(
        entry,
        spec,
        index,
        partitionFieldsForWrite(
          table,
          spec,
          leaf.partitionFields.filter((field) => ids.has(field.id)),
        ),
      );
    }
  }
}

async function applyManifestEntry(
  options: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  { rewriteFiles, removed }: ManifestChanges,
  file: V4TrackedFile,
  change: FileChange,
): Promise<void> {
  const { sequence, snapshotId } = options;
  if (file.contentType === TrackedContent.Data) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      `Missing manifest info for ${file.location}`,
    );
  }
  const info = file.manifestInfo;
  const oldMask = info.dv && decodeMumblingBitmap(info.dv);
  const deletedPositions: bigint[] = [];
  const replacedPositions: bigint[] = [];
  const untouched: {
    entry: ManifestEntry;
    spec: PartitionSpec;
    fields: readonly Field[];
  }[] = [];
  let rewriting = false;
  let minimumSequence: bigint | undefined;

  function leafEntry(
    entry: ManifestEntry,
    spec: PartitionSpec,
    index: number,
    fields: readonly Field[],
  ): void {
    if (entry.status === EntryStatus.Deleted || oldMask?.has(BigInt(index))) {
      return;
    }
    if (entry.file.content === FileContent.Data) {
      if (rewriteFiles.has(entry.file.path)) {
        rewriting = true;
        return;
      }
      const materialized = stager.trackedData(
        entry.file,
        spec,
        dataTracking(entry),
        fields,
      );
      const operation = change(entry, materialized, spec, fields);
      if (operation === 'replace') {
        replacedPositions.push(BigInt(index));
      } else if (operation === 'delete') {
        deletedPositions.push(BigInt(index));
      }
      if (operation) {
        return;
      }
      if (rewriteFiles.size) {
        untouched.push({ entry, spec, fields });
      }
    } else if (removed.has(fileIdentity(entry.file))) {
      deletedPositions.push(BigInt(index));
      return;
    }
    const entrySequence = entry.dataSequenceNumber;
    if (
      entrySequence !== null &&
      (minimumSequence === undefined || entrySequence < minimumSequence)
    ) {
      minimumSequence = entrySequence;
    }
  }

  await visitManifestEntries(
    options, stager, file, info.formatVersion, leafEntry,
  );
  if (rewriting) {
    for (const { entry, spec, fields } of untouched) {
      stager.direct(
        stager.trackedData(
          entry.file,
          spec,
          { ...dataTracking(entry), status: trackingStatus.Existing },
          fields,
        ),
        fields,
      );
    }
    return;
  }
  if (!deletedPositions.length && !replacedPositions.length) {
    stager.direct({ ...file, tracking: retainedTracking(file.tracking) });
    return;
  }
  const positions = new Set([...deletedPositions, ...replacedPositions]);
  if (oldMask) {
    for (const position of oldMask.positions()) {
      positions.add(position);
    }
  }
  const dv = encodeMumblingBitmap(positions);
  const updated: V4TrackedManifestFile = {
    ...file,
    tracking: {
      ...retainedTracking(file.tracking),
      status: trackingStatus.Modified,
      modifiedSnapshotId: snapshotId,
      ...(deletedPositions.length && {
        deletedPositions: encodeMumblingBitmap(deletedPositions),
      }),
      ...(replacedPositions.length && {
        replacedPositions: encodeMumblingBitmap(replacedPositions),
      }),
    },
  };
  updated.manifestInfo = {
    ...updated.manifestInfo,
    dv,
    minSequenceNumber: minimumSequence ?? sequence,
  };
  stager.direct(updated);
}

function finalizesLegacyManifest(
  options: V4SnapshotManifestOptions,
  file: V4TrackedManifestFile,
): boolean {
  return options.content.rewrite?.finalizeV4 === true &&
    file.manifestInfo.formatVersion === 0;
}

async function verifyFinalizedManifest(
  io: V4SnapshotManifestOptions['io'],
  table: V4SnapshotManifestOptions['table'],
  file: V4TrackedManifestFile,
  rewriteFiles: ManifestChanges['rewriteFiles'],
): Promise<void> {
  const { loaded } = await loadV4LegacyManifest(io, table, file);
  const stranded = loaded.entries.some((entry) =>
    entry.status !== EntryStatus.Deleted &&
    (entry.file.content !== FileContent.Data ||
      !rewriteFiles.has(entry.file.path))
  );
  if (stranded) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Cannot finalize v4 with a live legacy entry in ${file.location}`,
    );
  }
}

export async function applyParentManifests(
  options: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  changes: ManifestChanges,
): Promise<boolean> {
  const { io, table, parent, encryption } = options;
  const { removed, vectors, rewriteFiles, updates } = changes;
  const change = trackChangedFiles(options, stager, changes);
  const prior =
    parent?.['root-manifest'] !== undefined
      ? await readV4Root(io, table, parent, encryption?.kms)
      : undefined;
  const parents = prior?.files ?? [];
  if (parent && !prior) {
    const manifests = await preserveInlineManifestOrigins(
      io, table, parent,
      await loadSnapshotManifests(io, parent, table, encryption?.kms),
      encryption?.kms,
    );
    for (const manifest of manifests) {
      parents.push(await stager.legacy(manifest, false, async (file) => {
        if (!removed.has(fileIdentity(file))) {
          await checkDataFileRowCount(
            io, rewriteFiles.get(file.path) ?? file, encryption?.kms,
          );
        }
      }));
    }
  }
  for (const file of parents) {
    if (!liveTracking(file)) {
      continue;
    }
    if (file.contentType === TrackedContent.Data) {
      applyInlineEntry(
        options, stager, rewriteFiles, file, prior?.partitionFields ?? [],
        prior?.schemaId, change,
      );
      continue;
    }
    if (finalizesLegacyManifest(options, file)) {
      await verifyFinalizedManifest(io, table, file, rewriteFiles);
      continue;
    }
    if (
      !removed.size &&
      !vectors.size &&
      !rewriteFiles.size &&
      !updates?.size
    ) {
      stager.direct({ ...file, tracking: retainedTracking(file.tracking) });
      continue;
    }
    await applyManifestEntry(options, stager, changes, file, change);
  }
  return Boolean(prior);
}
