import type { DeletionVector } from './deletion-vector.js';

export const vectorMaskReaders = new WeakMap<
  DeletionVector,
  (start: bigint, mask: Uint8Array) => number
>();

// Counts only newly marked rows so overlapping sources can share a mask.
export function markDeletionVectorRows(
  vector: DeletionVector,
  start: bigint,
  mask: Uint8Array,
): number | undefined {
  return vectorMaskReaders.get(vector)?.(start, mask);
}
