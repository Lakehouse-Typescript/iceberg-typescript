import { IcebergError } from '../../../errors.js';
import { manifestMergeBins } from '../../../maintenance/manifest-merge.js';
import { EntryStatus } from '../../../manifests/index.js';
import type {
  HistoricalPartitionLayout, ManifestEntry, ManifestFile,
} from '../../../manifests/index.js';
import type { ManifestStager } from './stager.js';

function mergedManifestEntries(
  source: readonly ManifestEntry[],
  snapshotId: bigint,
): ManifestEntry[] {
  const entries: ManifestEntry[] = [];
  for (const entry of source) {
    if (entry.snapshotId === snapshotId) {
      entries.push(entry);
    } else if (entry.status !== EntryStatus.Deleted) {
      entries.push({ ...entry, status: EntryStatus.Existing });
    }
  }
  return entries;
}

export async function mergeSmallManifests(
  stager: ManifestStager,
  manifests: ManifestFile[],
  snapshotId: bigint,
  targetSize: bigint,
  minimumCount: number,
  requireSequences: boolean,
): Promise<ManifestFile[]> {
  const merged: ManifestFile[] = [];
  for (const { bin, first, specId } of manifestMergeBins(
    manifests,
    snapshotId,
    targetSize,
  )) {
    const canMerge = (items: ManifestFile[]) =>
      items.length > 1 &&
      (items.length >= minimumCount || !first || !items.includes(first));
    if (!canMerge(bin)) {
      for (const manifest of bin) {
        merged.push(manifest);
      }
      continue;
    }
    const spec = stager.spec(specId);
    const layouts = new Map<
      string,
      {
        items: ManifestFile[];
        entries: ManifestEntry[];
        historicalLayout: HistoricalPartitionLayout | undefined;
      }
    >();
    for (const manifest of bin) {
      const input = await stager.readEntries(manifest, spec);
      const entries = await stager.fileSequences.recover(
        mergedManifestEntries(input.entries, snapshotId),
      );
      if (requireSequences && entries.some((entry) =>
        entry.status !== EntryStatus.Added &&
        (entry.dataSequenceNumber == null || entry.fileSequenceNumber == null)
      )) {
        merged.push(manifest);
        continue;
      }
      const key = JSON.stringify(
        input.historicalLayout ? [...input.historicalLayout.types] : null,
      );
      const layout = layouts.get(key) ?? {
        items: [], entries: [], historicalLayout: input.historicalLayout,
      };
      layout.items.push(manifest);
      for (const entry of entries) {
        layout.entries.push(entry);
      }
      layouts.set(key, layout);
    }
    for (const { items, entries, historicalLayout } of layouts.values()) {
      if (!canMerge(items)) {
        for (const manifest of items) {
          merged.push(manifest);
        }
        continue;
      }
      for (const manifest of items) {
        stager.discard(manifest.path);
      }
      if (entries.length) {
        const [manifest] = items;
        if (!manifest) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Missing input while merging manifests',
          );
        }
        merged.push(
          ...stager.stage(
            spec,
            manifest.content,
            entries,
            undefined,
            historicalLayout,
          ),
        );
      }
    }
  }
  return merged;
}
