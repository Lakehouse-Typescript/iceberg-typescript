import { catalogError } from '../../../errors.js';
import type { IcebergRestServerOptions } from '../../types.js';

const defaultBatchSize = 100;
const defaultLifetimeMs = 30 * 60 * 1000;
const maxBatchSize = 10_000;
const startInclusiveProperty = 'rest-scan-planning.start-snapshot-inclusive';

export function createScanPlanConfig(options: IcebergRestServerOptions) {
  const batchSize = options.scanPlanBatchSize ?? defaultBatchSize;
  if (
    !Number.isSafeInteger(batchSize) ||
    batchSize < 1 ||
    batchSize > maxBatchSize
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid scan plan batch size');
  }
  const lifetimeMs = options.scanPlanLifetimeMs ?? defaultLifetimeMs;
  if (
    !Number.isSafeInteger(lifetimeMs) ||
    lifetimeMs < 1 ||
    lifetimeMs > 0x7fffffff
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid scan plan lifetime');
  }
  const startSnapshotInclusive =
    options.properties?.[startInclusiveProperty] ?? 'false';
  if (startSnapshotInclusive !== 'true' && startSnapshotInclusive !== 'false') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid incremental scan start convention',
    );
  }
  return { batchSize, lifetimeMs, startSnapshotInclusive };
}
