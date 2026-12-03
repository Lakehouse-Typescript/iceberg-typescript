import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import { EntryStatus } from '../../manifests/index.js';
import type { SnapshotPreparationContext } from './prepare.js';
import { collectManifestChanges } from './root-manifest/changes.js';
import type { ManifestChanges } from './root-manifest/changes.js';
import { applyParentManifests } from './root-manifest/parent-manifests.js';
import { V4ManifestStager } from './root-manifest/stager.js';
import type { TransactionFiles } from '../../commit/transaction-files.js';
import type { PrewrittenManifest, PrewrittenNativeManifest }
  from '../append/types.js';
import { manifestTargetSize } from '../../maintenance/manifests/merge.js';
import type { V4TrackedDataFile } from '../../manifests/v4/types.js';
import { schemaFor } from '../../metadata/index.js';
import { retainedMetadataPath } from '../../metadata/location.js';

export interface V4SnapshotManifestOptions extends SnapshotPreparationContext {
  path: string;
  snapshotId: bigint;
  sequence: bigint;
  files: TransactionFiles | undefined;
}

function checkManifestTargets({ vectors, updates }: ManifestChanges): void {
  if (vectors.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown v4 deletion vector target ${vectors.keys().next().value}`,
    );
  }
  if (updates?.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown v4 column-file update target ${updates.keys().next().value}`,
    );
  }
}

async function stageChanges(
  options: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  hadPriorRoot: boolean,
  removed: ReadonlySet<string>,
): Promise<void> {
  const { content, snapshotId, sequence, files } = options;
  const consolidate =
    hadPriorRoot &&
    content.summary.operation === 'append' &&
    !removed.size &&
    !content.columnUpdates?.size &&
    !content.rewrite &&
    !content.imported?.length;
  for (const group of content.groups) {
    if (group.content === ManifestContent.Data) {
      await stager.append(
        group.spec,
        group.files.map((file) => ({
          status: EntryStatus.Added,
          snapshotId,
          dataSequenceNumber: group.dataSequenceNumber ?? null,
          fileSequenceNumber: null,
          file,
        })),
        group.historicalLayout,
        consolidate,
      );
    }
  }
  if (content.rewrite) {
    for (const group of content.rewrite.groups) {
      stager.rewriteLeaves(
        group.spec,
        group.entries,
        group.historicalLayout,
        content.rewrite.targetSizeBytes,
      );
    }
  }
  for (const item of content.imported ?? []) {
    const {
      manifest, minimumDataSequence, files: additions, fileAliases, rewrite,
      native,
    } = item;
    for (const [raw, resolved] of fileAliases) {
      files?.addAlias(raw, resolved);
    }
    if (native) {
      stageNativeManifest(options, stager, item, native);
      continue;
    }
    if (rewrite) {
      await stager.append(
        stager.spec(manifest.partitionSpecId),
        additions.map((file, index) => ({
          status: EntryStatus.Added,
          snapshotId,
          dataSequenceNumber: item.dataSequences?.[index] ?? null,
          fileSequenceNumber: null,
          file,
        })),
        rewrite,
        false,
      );
      continue;
    }
    files?.addDependencies(
      manifest.path,
      additions.map((file) => file.path),
    );
    stager.direct(
      await stager.legacy(
        {
          ...manifest,
          snapshotId,
          sequenceNumber: sequence,
          minSequenceNumber: minimumDataSequence ?? sequence,
        },
        true,
      ),
    );
  }
}

function stageNativeManifest(
  { table, snapshotId }: V4SnapshotManifestOptions,
  stager: V4ManifestStager,
  item: PrewrittenManifest,
  native: PrewrittenNativeManifest,
): void {
  schemaFor(table, native.schemaId);
  const { entries } = native;
  const bySpec = new Map<number, V4TrackedDataFile[]>();
  for (const [index, { file, specId }] of entries.entries()) {
    const group = bySpec.get(specId) ?? [];
    const validated = item.files[index];
    group.push({
      ...file,
      tracking: { ...file.tracking, snapshotId },
      location: validated && !file.deletionVector
        ? retainedMetadataPath(table.location, validated.path)
        : file.location,
    });
    bySpec.set(specId, group);
  }
  const target = manifestTargetSize(table);
  for (const [specId, group] of bySpec) {
    stager.writeSizedLeaves(
      stager.spec(specId), group, native.partitionFields, target, native,
    );
  }
}

export async function prepareV4SnapshotManifest(
  options: V4SnapshotManifestOptions,
) {
  const stager = new V4ManifestStager(options);
  const changes = collectManifestChanges(options.content);
  const hadPriorRoot = await applyParentManifests(options, stager, changes);
  checkManifestTargets(changes);
  await stageChanges(options, stager, hadPriorRoot, changes.removed);
  return { ...stager.finish(), columnVectors: changes.columnVectors };
}
