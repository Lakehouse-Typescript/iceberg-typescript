import { IcebergError } from '../errors.js';
import {
  MANIFEST_TARGET_SIZE, DEFAULT_MANIFEST_TARGET_SIZE,
} from '../table/properties.js';
import type { ManifestFile } from '../manifests/index.js';
import { positiveLongProperty } from '../metadata/values.js';
import type { TableMetadata } from '../metadata/index.js';

export function manifestTargetSize(table: TableMetadata): bigint {
  const property = MANIFEST_TARGET_SIZE;
  const text = table.properties?.[property];
  if (text === undefined) {
    return DEFAULT_MANIFEST_TARGET_SIZE;
  }
  return positiveLongProperty(text, property);
}

function packFromEnd(
  manifests: readonly ManifestFile[],
  target: bigint,
): ManifestFile[][] {
  const batches: ManifestFile[][] = [];
  let batch: ManifestFile[] = [];
  let size = 0n;
  for (let i = manifests.length - 1; i >= 0; i--) {
    const manifest = manifests[i];
    if (!manifest) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing manifest during merge');
    }
    if (batch.length && size + manifest.length > target) {
      batches.push(batch.reverse());
      batch = [];
      size = 0n;
    }
    batch.push(manifest);
    size += manifest.length;
  }
  if (batch.length) {
    batches.push(batch.reverse());
  }
  return batches.reverse();
}

export function* manifestMergeBins(
  manifests: readonly ManifestFile[],
  snapshotId: bigint,
  target: bigint,
) {
  for (const content of [0, 1]) {
    const bySpec = new Map<number, ManifestFile[]>();
    let first: ManifestFile | undefined;
    for (const manifest of manifests) {
      if (
        manifest.content !== content ||
        (manifest.addedFilesCount === 0 &&
          manifest.existingFilesCount === 0 &&
          manifest.snapshotId !== snapshotId)
      ) {
        continue;
      }
      first ??= manifest;
      const sameSpec = bySpec.get(manifest.partitionSpecId) ?? [];
      sameSpec.push(manifest);
      bySpec.set(manifest.partitionSpecId, sameSpec);
    }
    for (const [specId, group] of [...bySpec].sort(([a], [b]) => b - a)) {
      for (const bin of packFromEnd(group, target)) {
        yield { bin, first, specId };
      }
    }
  }
}
