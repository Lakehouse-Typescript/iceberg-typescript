import { decodeMumblingBitmap } from '../../deletes/mumbling-bitmap.js';
import type { PredicateMetrics } from '../../predicate/index.js';
import { v4LeafBounds } from './file-statistics.js';
import type { V4TrackedFile } from './codec.js';

export function matchesV4Leaf(
  file: V4TrackedFile,
  predicate: ((metrics: PredicateMetrics) => boolean) | undefined,
): boolean {
  if (!hasLiveLeafFiles(file)) {
    return false;
  }
  const bounds = predicate && v4LeafBounds(file);
  return !bounds || !predicate || predicate(bounds);
}

function hasLiveLeafFiles(file: V4TrackedFile): boolean {
  const info = file.manifestInfo;
  if (!info) {
    return true;
  }
  if (
    info.addedFilesCount + info.existingFilesCount +
    info.modifiedFilesCount === 0
  ) {
    return false;
  }
  // Counts describe leaf contents. A root bitmap can mask all entries.
  if (info.dv) {
    const mask = decodeMumblingBitmap(info.dv);
    if (BigInt(mask.cardinality) === file.recordCount) {
      return false;
    }
  }
  return true;
}
