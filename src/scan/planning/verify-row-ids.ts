import { IcebergError } from '../../errors.js';
import { fileReadSignal, type FileIO } from '../../io/files/file-io.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { EntryStatus, ManifestContent } from '../../manifests/model.js';
import type { ManifestReadDescriptor } from '../../manifests/model.js';
import { loadManifest } from '../../manifests/read-manifest.js';
import type { PartitionSpec, Snapshot } from '../../metadata/index.js';

export function hasAvroRowIdAllocations(snapshot: Snapshot): boolean {
  return snapshot['manifest-list'] !== undefined &&
    snapshot['first-row-id'] !== undefined;
}

export async function verifyAvroRowIdAllocations(
  io: FileIO,
  manifests: readonly ManifestReadDescriptor[],
  specs: ReadonlyMap<number, PartitionSpec>,
  nextRowId: bigint | undefined,
  readLimits: ReadLimits | undefined,
): Promise<void> {
  const ranges: { start: bigint; end: bigint; path: string }[] = [];
  const signal = fileReadSignal(io);
  for (const manifest of manifests) {
    if (manifest.content !== ManifestContent.Data) {
      continue;
    }
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown manifest partition spec ${manifest.partitionSpecId}`,
      );
    }
    signal?.throwIfAborted();
    const { entries } = await loadManifest(
      io, manifest, spec, undefined, false, readLimits,
    );
    for (const { file, status } of entries) {
      const { firstRowId: start, recordCount, path } = file;
      if (status === EntryStatus.Deleted || start == null ||
          recordCount === 0n) {
        continue;
      }
      const end = start + recordCount;
      if (nextRowId !== undefined && end > nextRowId) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Row ID allocation exceeds next-row-id in ${path}`,
        );
      }
      ranges.push({ start, end, path });
    }
  }
  ranges.sort((a, b) => {
    if (a.start < b.start) {
      return -1;
    }
    return a.start > b.start ? 1 : 0;
  });
  let previous: (typeof ranges)[number] | undefined;
  for (const range of ranges) {
    if (previous && range.start < previous.end) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Overlapping row ID allocations in ${previous.path} and ${range.path}`,
      );
    }
    previous = range;
  }
}
