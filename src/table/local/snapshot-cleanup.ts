import { GC_ENABLED } from '../properties.js';
import { IcebergError } from '../../errors.js';
import type {
  SnapshotCleanupLevel,
  SnapshotFileCleanup,
} from '../../maintenance/expiration/files.js';
import { isLocalFileIO, localFileIO } from '../../io/local/file-io.js';
import { cleanupFileKey } from '../../io/files/identity.js';
import { localCleanupTarget } from '../../io/local/path.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { FileIO } from '../../io/files/file-io.js';

export function assertSnapshotCleanupEnabled(
  metadata: TableMetadata,
  level: SnapshotCleanupLevel,
): void {
  if (
    level !== 'none' &&
    (metadata.properties?.[GC_ENABLED] ?? 'true').toLowerCase() !== 'true'
  ) {
    throw new IcebergError(
      'INVALID_OPERATION', 'Snapshot file cleanup requires gc.enabled=true',
    );
  }
}

/**
 * Returns deletion paths for files reachable only from expired snapshots.
 * Retained snapshots, current metadata, and supplied peer tables protect any
 * storage aliases for the same file.
 */
export async function planLocalSnapshotCleanup(
  requests: SnapshotFileCleanup[],
  after: TableMetadata,
  metadataLocation: string,
  peers: readonly { state: TableMetadata; location: string }[] = [],
  io: FileIO = localFileIO,
): Promise<string[]> {
  const { planSnapshotFileCleanup, retainedSnapshotFiles } =
    await import('../../maintenance/expiration/files.js');
  const selected = new Map<string, string>();
  const protectedTargets = new Set<string>();
  for (const request of requests) {
    assertSnapshotCleanupEnabled(after, request.level);
    const { candidates, retained } = await planSnapshotFileCleanup(
      io,
      request,
      after,
    );
    retained.add(metadataLocation);
    if (candidates.size) {
      for (const peer of peers) {
        retained.add(peer.location);
        const files = await retainedSnapshotFiles(
          io,
          peer.state,
          request.level === 'all',
          request.encryption,
        );
        for (const file of files) {
          retained.add(file);
        }
      }
    }
    if (!isLocalFileIO(io)) {
      for (const path of retained) {
        protectedTargets.add(cleanupFileKey(path));
      }
      for (const path of candidates) {
        selected.set(path, cleanupFileKey(path));
      }
      continue;
    }
    for (const path of retained) {
      const resolved = await localCleanupTarget(path);
      if (resolved) {
        protectedTargets.add(resolved.target);
      }
      candidates.delete(path);
    }
    for (const path of candidates) {
      const resolved = await localCleanupTarget(path);
      if (resolved) {
        selected.set(resolved.path, resolved.target);
      }
    }
  }
  return [...selected].flatMap(([path, target]) =>
    protectedTargets.has(target) ? [] : [path],
  );
}
