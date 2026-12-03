import { createHash } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { catalogError } from '../../errors.js';
import {
  basename,
  dirname,
  parse,
  relative,
  resolve,
  sep,
} from 'node:path';
export {
  isRemoteMetastorePath,
  metastoreDirectory,
  metastoreLocation,
  metastoreMetadataRoot,
  metastoreObjectLocation,
  stagedTableLocationReservationLifetimeMs,
} from './base.js';
import {
  createStorageLocationPathCache,
  isStorageLocationWithin,
  normalizeStorageLocation,
  storageLocationIdentity,
  storageLocationPrefixEntries,
  storageLocationsOverlap,
  type StorageLocationPathCache,
} from '../../../io/locations/storage-location.js';
import type { FileIO } from '../../../io/files/file-io.js';

export function tableLocationPrefixHashes(
  location: string,
  pathCache?: StorageLocationPathCache,
): readonly { hash: string; isRoot: boolean }[] | undefined {
  return prefixHashes(location, pathCache);
}

export interface TableLocationOverlapPrefixHashes {
  all: readonly string[];
  roots: readonly string[];
}

export function tableLocationOverlapPrefixHashes(
  location: string,
  pathCache?: StorageLocationPathCache,
): TableLocationOverlapPrefixHashes | undefined {
  const prefixes = tableLocationPrefixHashes(location, pathCache);
  if (!prefixes) {
    return;
  }
  const all = new Set(prefixes.map(({ hash }) => hash));
  const roots = new Set(
    prefixes.filter(({ isRoot }) => isRoot).map(({ hash }) => hash),
  );
  return all.size && roots.size
    ? { all: [...all], roots: [...roots] }
    : undefined;
}

function prefixHashes(
  location: string,
  pathCache?: StorageLocationPathCache,
): readonly { hash: string; isRoot: boolean }[] | undefined {
  return storageLocationPrefixEntries(location, pathCache)?.map(({
    key,
    isRoot,
  }) => ({
    hash: createHash('sha256').update(key).digest('hex'),
    isRoot,
  }));
}

export function tableLocationAdvisoryLockKeys(
  location: string,
): readonly { key: string; isRoot: boolean }[] | undefined {
  const normalized = normalizeStorageLocation(location);
  if (!normalized) {
    return;
  }
  if (normalized.kind === 'remote') {
    return storageLocationPrefixEntries(location)?.map(({ key, isRoot }) => ({
      key,
      isRoot,
    }));
  }
  const prefixes = new Map<string, boolean>();
  for (const path of normalized.localPaths) {
    try {
      const localPath = canonicalLocalPath(path);
      const localRoot = parse(localPath).root;
      if (!localRoot) {
        continue;
      }
      const storage = 'local:' + localRoot.replace(/[\\/]+$/u, '');
      const relativePath = relative(localRoot, localPath);
      const rootedPath = relativePath
        ? '/' + relativePath.split(sep).join('/')
        : '';
      const root = storage + rootedPath;
      const locations = new Set<string>([storage]);
      for (let index = 0; index < rootedPath.length; index += 1) {
        if (rootedPath[index] === '/') {
          locations.add(storage + rootedPath.slice(0, index));
        }
      }
      locations.add(root);
      for (const key of locations) {
        prefixes.set(key, (prefixes.get(key) ?? false) || key === root);
      }
    } catch {
      return;
    }
  }
  return prefixes.size
    ? [...prefixes].map(([key, isRoot]) => ({ key, isRoot }))
    : undefined;
}

function canonicalLocalPath(location: string): string {
  const path = resolve(location);
  let current = path;
  const suffix: string[] = [];
  for (;;) {
    try {
      return resolve(realpathSync(current), ...suffix);
    } catch (error) {
      if (
        typeof error !== 'object' || error === null ||
        !('code' in error) || error.code !== 'ENOENT'
      ) {
        throw error;
      }
      const parent = dirname(current);
      if (parent === current) {
        throw error;
      }
      suffix.unshift(basename(current));
      current = parent;
    }
  }
}

export function isLocationWithinRoot(
  root: string,
  location: string,
  pathCache?: StorageLocationPathCache,
): boolean {
  return isStorageLocationWithin(root, location, pathCache);
}

export function isLocationStrictlyWithinRoot(
  root: string,
  location: string,
  pathCache?: StorageLocationPathCache,
): boolean {
  return isLocationWithinRoot(root, location, pathCache) &&
    !isLocationWithinRoot(location, root, pathCache);
}

export function isSameLocation(
  left: string,
  right: string,
  pathCache?: StorageLocationPathCache,
): boolean {
  return isLocationWithinRoot(left, right, pathCache) &&
    isLocationWithinRoot(right, left, pathCache);
}

export function locationIdentity(
  location: string,
  pathCache?: StorageLocationPathCache,
): string {
  return storageLocationIdentity(location, pathCache);
}

export function assertLocationWithinRoot(
  root: string,
  location: string,
  code: 'INVALID_ARGUMENT' | 'INVALID_METADATA' = 'INVALID_ARGUMENT',
  pathCache?: StorageLocationPathCache,
): void {
  if (!isLocationWithinRoot(root, location, pathCache)) {
    throw catalogError(
      code,
      code === 'INVALID_METADATA'
        ? 'Table metadata references a path outside its table location'
        : 'Table paths must stay within their warehouse location',
    );
  }
}

export function assertLocationStrictlyWithinRoot(
  root: string,
  location: string,
  code: 'INVALID_ARGUMENT' | 'INVALID_METADATA' = 'INVALID_ARGUMENT',
  pathCache?: StorageLocationPathCache,
): void {
  if (!isLocationStrictlyWithinRoot(root, location, pathCache)) {
    throw catalogError(
      code,
      code === 'INVALID_METADATA'
        ? 'Table metadata references a location outside its namespace'
        : 'Table locations must be inside their namespace location',
    );
  }
}

export async function assertTableLocationEmpty(
  io: FileIO,
  location: string,
  signal?: AbortSignal,
): Promise<void> {
  const { localFileIO } = await import('../../../io/local/file-io.js');
  let files: AsyncIterable<unknown, unknown, unknown> | undefined;
  if (io === localFileIO || io.listFiles === localFileIO.listFiles) {
    const { listLocalFilesIncludingHidden } =
      await import('../../../io/local/listing.js');
    files = listLocalFilesIncludingHidden(location, signal);
  } else if (io.listFiles) {
    files = io.listFiles(location, signal);
  }
  if (!files) {
    return;
  }
  signal?.throwIfAborted();
  for await (const _file of files) {
    signal?.throwIfAborted();
    throw catalogError(
      'INVALID_ARGUMENT', 'Table locations must be empty when created',
    );
  }
}

export function locationsOverlap(
  left: string,
  right: string,
  pathCache?: StorageLocationPathCache,
): boolean {
  return storageLocationsOverlap(left, right, pathCache);
}

export { createStorageLocationPathCache };
export type { StorageLocationPathCache };
