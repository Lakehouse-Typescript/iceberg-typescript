import { createHash } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { catalogError } from '../errors.js';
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
} from './location-base.js';
import {
  isStorageLocationWithin,
  normalizeStorageLocation,
  storageLocationIdentity,
  storageLocationPrefixEntries,
  storageLocationsOverlap,
} from '../../io/storage-location.js';
import type { FileIO } from '../../io/file-io.js';

export function tableLocationPrefixHashes(
  location: string,
): readonly { hash: string; isRoot: boolean }[] | undefined {
  return prefixHashes(location);
}

export interface TableLocationOverlapPrefixHashes {
  all: readonly string[];
  roots: readonly string[];
}

export function tableLocationOverlapPrefixHashes(
  location: string,
): TableLocationOverlapPrefixHashes | undefined {
  const prefixes = tableLocationPrefixHashes(location);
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
): readonly { hash: string; isRoot: boolean }[] | undefined {
  return storageLocationPrefixEntries(location)?.map(({ key, isRoot }) => ({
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
  for (const path of normalized.localPaths ?? []) {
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
): boolean {
  return isStorageLocationWithin(root, location);
}

export function isLocationStrictlyWithinRoot(
  root: string,
  location: string,
): boolean {
  return isLocationWithinRoot(root, location) &&
    !isLocationWithinRoot(location, root);
}

export function isSameLocation(left: string, right: string): boolean {
  return isLocationWithinRoot(left, right) &&
    isLocationWithinRoot(right, left);
}

export function locationIdentity(location: string): string {
  return storageLocationIdentity(location);
}

export function assertLocationWithinRoot(
  root: string,
  location: string,
  code: 'INVALID_ARGUMENT' | 'INVALID_METADATA' = 'INVALID_ARGUMENT',
): void {
  if (!isLocationWithinRoot(root, location)) {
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
): void {
  if (!isLocationStrictlyWithinRoot(root, location)) {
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
  const { localFileIO } = await import('../../io/local/file-io.js');
  let files: AsyncIterable<unknown, unknown, unknown> | undefined;
  if (io === localFileIO || io.listFiles === localFileIO.listFiles) {
    const { listLocalFilesIncludingHidden } =
      await import('../../io/local/listing.js');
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

export function locationsOverlap(left: string, right: string): boolean {
  return storageLocationsOverlap(left, right);
}
