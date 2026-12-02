import { createHash } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { catalogError } from '../errors.js';
import {
  basename,
  dirname,
  isAbsolute,
  parse,
  relative,
  resolve,
  sep,
} from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  isRemoteMetastorePath,
} from './location-base.js';
export {
  isRemoteMetastorePath,
  metastoreDirectory,
  metastoreLocation,
  metastoreMetadataRoot,
  metastoreObjectLocation,
  stagedTableLocationReservationLifetimeMs,
} from './location-base.js';
import { literalHadoopPath } from '../../metadata/location.js';
import { remoteFileIdentity } from '../../io/file-identity.js';
import type { FileIO } from '../../io/file-io.js';

export function tableLocationPrefixHashes(
  location: string,
): readonly { hash: string; isRoot: boolean }[] | undefined {
  if (!isRemoteMetastorePath(location)) {
    return;
  }
  try {
    const url = new URL(location);
    if (!url.host) {
      return;
    }
    const credentials = url.username || url.password
      ? `${url.username}${url.password ? `:${url.password}` : ''}@`
      : '';
    const authority = `${url.protocol}//${credentials}${url.host}`;
    const path = url.pathname.replace(/\/+$/u, '');
    const root = authority + path;
    const prefixes = new Set<string>([authority]);
    for (let index = 0; index < path.length; index += 1) {
      if (path[index] === '/') {
        prefixes.add(authority + path.slice(0, index));
      }
    }
    prefixes.add(root);
    return [...prefixes].map((prefix) => ({
      hash: createHash('sha256').update(prefix).digest('hex'),
      isRoot: prefix === root,
    }));
  } catch {
    return;
  }
}

export interface TableLocationOverlapPrefixHashes {
  all: readonly string[];
  roots: readonly string[];
}

export function tableLocationOverlapPrefixHashes(
  location: string,
): TableLocationOverlapPrefixHashes | undefined {
  if (/^(?:abfss?|wasbs?):\/\//iu.test(location)) {
    return;
  }
  const schemeEnd = location.indexOf('://');
  if (schemeEnd < 0) {
    return;
  }
  const scheme = location.slice(0, schemeEnd).toLowerCase();
  const schemes = /^s3[an]?$/u.test(scheme)
    ? ['s3', 's3a', 's3n']
    : [scheme];
  const all = new Set<string>();
  const roots = new Set<string>();
  for (const candidateScheme of schemes) {
    const prefixes = tableLocationPrefixHashes(
      `${candidateScheme}://${location.slice(schemeEnd + 3)}`,
    );
    if (!prefixes) {
      return;
    }
    for (const prefix of prefixes) {
      all.add(prefix.hash);
      if (prefix.isRoot) {
        roots.add(prefix.hash);
      }
    }
  }
  return all.size && roots.size
    ? { all: [...all], roots: [...roots] }
    : undefined;
}

export function tableLocationAdvisoryLockKeys(
  location: string,
): readonly { key: string; isRoot: boolean }[] | undefined {
  const identity = remoteFileIdentity(location);
  let storage: string;
  let path: string;
  if (identity) {
    storage = identity.storage;
    path = identity.path.replace(/\/+$/u, '') || '/';
  } else {
    try {
      const localPath = canonicalLocalPath(location);
      const localRoot = parse(localPath).root;
      if (!localRoot) {
        return;
      }
      storage = 'local:' + localRoot.replace(/[\\/]+$/u, '');
      const relativePath = relative(localRoot, localPath);
      path = relativePath
        ? '/' + relativePath.split(sep).join('/')
        : '/';
    } catch {
      return;
    }
  }
  const root = storage + path;
  const prefixes = new Set<string>([storage]);
  for (let index = 0; index < path.length; index += 1) {
    if (path[index] === '/') {
      prefixes.add(storage + path.slice(0, index));
    }
  }
  prefixes.add(root);
  return [...prefixes].map((key) => ({ key, isRoot: key === root }));
}

function canonicalLocalPath(location: string): string {
  const path = /^file:/i.test(location)
    ? resolve(literalHadoopPath(location) ?? fileURLToPath(location))
    : resolve(location);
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

function remotePath(location: string): { storage: string; path: string } {
  const identity = remoteFileIdentity(location);
  if (!identity) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog location');
  }
  return {
    storage: identity.storage.toLowerCase(),
    path: identity.path.replace(/\/+$/u, '') || '/',
  };
}

function pathWithin(root: string, location: string): boolean {
  const rootIsRemote = isRemoteMetastorePath(root);
  if (rootIsRemote !== isRemoteMetastorePath(location)) {
    return false;
  }
  if (rootIsRemote) {
    const base = remotePath(root);
    const candidate = remotePath(location);
    return base.storage === candidate.storage && (
      candidate.path === base.path ||
      candidate.path.startsWith(base.path === '/' ? '/' : base.path + '/')
    );
  }
  const base = canonicalLocalPath(root);
  const candidate = canonicalLocalPath(location);
  const path = relative(base, candidate);
  return path === '' || (
    path !== '..' && !path.startsWith('..' + sep) && !isAbsolute(path)
  );
}

export function isLocationWithinRoot(
  root: string,
  location: string,
): boolean {
  try {
    return pathWithin(root, location);
  } catch {
    return false;
  }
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
  if (isRemoteMetastorePath(location)) {
    const remote = remotePath(location);
    return `remote:${remote.storage}\0${remote.path}`;
  }
  return `local:${canonicalLocalPath(location)}`;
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
  return isLocationWithinRoot(left, right) ||
    isLocationWithinRoot(right, left);
}
