import { LONG_MAX } from '../../metadata/schema/values.js';
import { FileContent } from '../../manifests/index.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { Snapshot } from '../../metadata/index.js';
import type { ContentGroup } from '../index.js';

export function emptySnapshotTotals() {
  return {
    'total-records': 0n,
    'total-files-size': 0n,
    'total-data-files': 0n,
    'total-delete-files': 0n,
    'total-position-deletes': 0n,
    'total-equality-deletes': 0n,
  };
}

export function addSnapshotFileTotals(
  totals: ReturnType<typeof emptySnapshotTotals>,
  file: ContentFileDescriptor,
  sign = 1n,
): bigint {
  const size = file.contentSize ?? file.fileSize;
  totals['total-files-size'] += sign * size;
  if (file.content === FileContent.Data) {
    totals['total-data-files'] += sign;
    totals['total-records'] += sign * file.recordCount;
  } else {
    totals['total-delete-files'] += sign;
    const key =
      file.content === FileContent.PositionDeletes
        ? 'total-position-deletes'
        : 'total-equality-deletes';
    totals[key] += sign * file.recordCount;
  }
  return size;
}

/** Reports file removals and advances totals from the branch parent. */
export function snapshotSummary(
  parent: Snapshot | undefined,
  summary: Record<string, string>,
  groups: readonly Pick<ContentGroup, 'files'>[],
  removed: readonly ContentFileDescriptor[],
): Record<string, string> {
  const deltas = emptySnapshotTotals();
  for (const { files } of groups) {
    for (const file of files) {
      addSnapshotFileTotals(deltas, file);
    }
  }

  const result = { ...summary };
  if (removed.length) {
    const removals = {
      'removed-files-size': 0n,
      'removed-position-delete-files': 0n,
      'removed-position-deletes': 0n,
      'removed-dvs': 0n,
      'removed-equality-delete-files': 0n,
      'removed-equality-deletes': 0n,
    };
    for (const file of removed) {
      removals['removed-files-size'] +=
        addSnapshotFileTotals(deltas, file, -1n);
      if (file.content === FileContent.PositionDeletes) {
        const key =
          file.format === 'PUFFIN'
            ? 'removed-dvs'
            : 'removed-position-delete-files';
        removals[key]++;
        removals['removed-position-deletes'] += file.recordCount;
      } else if (file.content === FileContent.EqualityDeletes) {
        removals['removed-equality-delete-files']++;
        removals['removed-equality-deletes'] += file.recordCount;
      }
    }
    for (const [key, count] of Object.entries(removals)) {
      if (count > 0n) {
        result[key] ??= String(count);
      }
    }
  }
  for (const [key, delta] of Object.entries(deltas)) {
    const previous = parent ? parent.summary?.[key] : '0';
    if (previous === undefined || !/^\+?\d+$/.test(previous)) {
      continue;
    }
    const base = BigInt(previous);
    const total = base + delta;
    if (base <= LONG_MAX && total >= 0n && total <= LONG_MAX) {
      result[key] ??= String(total);
    }
  }
  return result;
}
