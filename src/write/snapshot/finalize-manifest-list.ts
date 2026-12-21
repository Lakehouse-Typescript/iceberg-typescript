import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  checkUnassignedFileLineage,
} from '../../io/checks/data-file-lineage.js';
import {
  checkDataFileRowCount,
} from '../../io/checks/data-file-count.js';
import { EntryStatus, loadManifest } from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  ManifestFile,
} from '../../manifests/index.js';
import {
  asLong, partitionSpecsById, requirePartitionSpec,
} from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';

export async function finalizeManifestListEntries(
  io: FileIO,
  table: TableMetadata,
  snapshotId: bigint,
  manifests: ManifestFile[],
  encryption: EncryptionOptions | undefined,
): Promise<{ manifests: ManifestFile[]; nextRowId: bigint | undefined }> {
  if (table['format-version'] === 1) {
    return { manifests, nextRowId: undefined };
  }
  const specs = partitionSpecsById(table);
  let nextRowId = table['next-row-id'];
  let finished: ManifestFile[] | undefined;
  for (const [index, original] of manifests.entries()) {
    const advertised = [
      original.existingFilesCount,
      original.addedFilesCount,
      original.deletedFilesCount,
      original.existingRowsCount,
      original.addedRowsCount,
      original.deletedRowsCount,
    ];
    const assignRowId = nextRowId !== undefined &&
      original.content === ManifestContent.Data &&
      original.firstRowId === null;
    // Verify retained legacy files before allocating their first row IDs.
    const adopting = assignRowId && original.snapshotId !== snapshotId;
    const completeCounts = adopting || advertised.includes(null);
    if (!assignRowId && !completeCounts) {
      continue;
    }
    // A rebased row change can reuse these manifests on its next attempt.
    const manifest = { ...original };
    (finished ??= manifests.slice())[index] = manifest;
    if (completeCounts) {
      const spec = requirePartitionSpec(specs, manifest.partitionSpecId);
      const counts: [number, number, number] = [0, 0, 0];
      const rows: [bigint, bigint, bigint] = [0n, 0n, 0n];
      for (const { file, snapshotId: entrySnapshotId, status } of
        (await loadManifest(io, manifest, spec)).entries) {
        if (
          adopting && status !== EntryStatus.Deleted && file.firstRowId == null
        ) {
          await validateUnassignedFileForAdoption(
            io, table, entrySnapshotId, file, encryption,
          );
        }
        counts[status]++;
        rows[status] += file.recordCount;
      }
      const observed = [...counts, ...rows];
      if (
        adopting &&
        advertised.some((value, i) => value !== null && value !== observed[i])
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Manifest counts do not match entries for row ID allocation: ${
            manifest.path}`,
        );
      }
      [
        manifest.existingFilesCount,
        manifest.addedFilesCount,
        manifest.deletedFilesCount,
      ] = counts;
      [
        manifest.existingRowsCount,
        manifest.addedRowsCount,
        manifest.deletedRowsCount,
      ] = rows;
    }
    if (assignRowId && nextRowId !== undefined) {
      if (
        manifest.addedRowsCount == null || manifest.existingRowsCount == null
      ) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Missing row counts in manifest ${manifest.path}`,
        );
      }
      manifest.firstRowId = nextRowId;
      nextRowId = asLong(
        nextRowId + manifest.addedRowsCount + manifest.existingRowsCount,
        'next row ID',
      );
    }
  }
  return { manifests: finished ?? manifests, nextRowId };
}

async function validateUnassignedFileForAdoption(
  io: FileIO,
  table: TableMetadata,
  entrySnapshotId: bigint | null,
  file: ContentFileDescriptor,
  encryption: EncryptionOptions | undefined,
): Promise<void> {
  const sourceSnapshotHasRowIds = entrySnapshotId !== null &&
    table.snapshots?.some((snapshot) =>
      snapshot['snapshot-id'] === entrySnapshotId &&
      snapshot['first-row-id'] != null
    );
  if (sourceSnapshotHasRowIds) {
    await checkUnassignedFileLineage(
      io, file, encryption, undefined, undefined, table['format-version'],
    );
  } else {
    await checkDataFileRowCount(io, file, encryption);
  }
}
