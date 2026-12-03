import type { ManifestFile } from '../model.js';

export interface ManifestListHeader {
  readonly layout: 'sequenced' | 'lineage' | undefined;
  readonly snapshotId: string | undefined;
  readonly sequenceNumber: string | undefined;
  readonly firstRowId: string | undefined;
}

const manifestListHeaders = new WeakMap<ManifestFile[], ManifestListHeader>();

export function setManifestListHeader(
  manifests: ManifestFile[],
  header: ManifestListHeader,
): void {
  manifestListHeaders.set(manifests, header);
}

export function getManifestListHeader(
  manifests: ManifestFile[],
): ManifestListHeader | undefined {
  return manifestListHeaders.get(manifests);
}

export function cloneManifestList(
  manifests: ManifestFile[],
): ManifestFile[] {
  const cloned = manifests.map((manifest) => ({
    ...manifest,
    keyMetadata: manifest.keyMetadata?.slice() ?? null,
    partitions: manifest.partitions?.map((partition) => ({
      ...partition,
      lowerBound: partition.lowerBound?.slice() ?? null,
      upperBound: partition.upperBound?.slice() ?? null,
    })) ?? null,
    ...(manifest.columnFilePaths && {
      columnFilePaths: [...manifest.columnFilePaths],
    }),
  }));
  const header = manifestListHeaders.get(manifests);
  if (header) {
    manifestListHeaders.set(cloned, header);
  }
  return cloned;
}
