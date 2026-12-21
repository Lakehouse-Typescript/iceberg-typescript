import { IcebergError } from '../../errors.js';
import type { SnapshotCleanupLevel } from './files.js';

export function snapshotCleanupLevel(value: unknown): SnapshotCleanupLevel {
  const level = value ?? 'none';
  if (level === 'none' || level === 'metadata-only' || level === 'all') {
    return level;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    'Snapshot cleanupLevel must be none, metadata-only, or all',
  );
}
