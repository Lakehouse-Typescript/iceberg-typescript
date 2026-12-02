import { realpathSync } from 'node:fs';
import {
  basename,
  dirname,
  isAbsolute,
  relative,
  resolve,
  sep,
} from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { literalHadoopPath } from '../metadata/location.js';
import {
  hasEncodedParentSegment,
  normalizeRemoteStorageLocation,
} from './storage-location-remote.js';

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;
const fileScheme = /^file:/iu;

export interface NormalizedStorageLocation {
  readonly kind: 'local' | 'remote';
  /** Canonical storage authority used for identity and overlap checks. */
  readonly storage: string;
  /** Raw, provider-significant remote path or resolved local path. */
  readonly path: string;
  /** Remote path with one terminal separator removed for prefix checks. */
  readonly containmentPath?: string;
  /** Canonical URL for comparison and catalog routing. */
  readonly canonicalLocation: string;
  /** Canonical URL origin used for index and lock keys. */
  readonly canonicalOrigin?: string;
  /** Original URL origin for resolving relative paths without changing I/O. */
  readonly origin?: string;
  /** Canonical URL origins that alias this storage authority. */
  readonly indexOrigins?: readonly string[];
  /** Possible local paths for Hadoop-style and ordinary file URIs. */
  readonly localPaths?: readonly string[];
  /** Alternate decoded path used by legacy Hadoop-style file URI reads. */
  readonly localFallbackPath?: string;
  /** Encoded parent segments that could escape the local or object root. */
  readonly hasEncodedParentSegment: boolean;
}

export function normalizeStorageLocation(
  input: string | URL,
): NormalizedStorageLocation | undefined {
  const source = input instanceof URL ? input.href : input;
  const localPaths = localPathCandidates(source);
  if (localPaths) {
    const primary = localPaths[0];
    if (!primary) {
      return;
    }
    const literal = typeof source === 'string'
      ? literalHadoopPath(source)
      : undefined;
    const fallback = literal && localPaths.length > 1
      ? localPaths[1]
      : undefined;
    return {
      kind: 'local',
      storage: 'file:',
      path: primary,
      canonicalLocation: pathToFileURL(primary).href,
      localPaths,
      ...(fallback !== undefined && source.includes('%') && {
        localFallbackPath: fallback,
      }),
      hasEncodedParentSegment: fileScheme.test(source) &&
        hasEncodedParentSegment(source),
    };
  }
  if (!uriScheme.test(source) || fileScheme.test(source)) {
    return;
  }
  return normalizeRemoteStorageLocation(source);
}

export function storageLocationIdentity(
  location: string | URL,
): string {
  const normalized = normalizeStorageLocation(location);
  if (!normalized) {
    return String(location);
  }
  if (normalized.kind === 'remote') {
    return JSON.stringify([
      normalized.storage,
      normalized.path.replace(/\/$/u, '') || '/',
    ]);
  }
  const identities = (normalized.localPaths ?? [normalized.path])
    .map(canonicalLocalPath)
    .sort();
  return JSON.stringify(['local', ...new Set(identities)]);
}

export function isStorageLocationWithin(
  root: string | URL,
  location: string | URL,
): boolean {
  try {
    const base = normalizeStorageLocation(root);
    const candidate = normalizeStorageLocation(location);
    if (
      !base || !candidate || base.kind !== candidate.kind ||
      base.hasEncodedParentSegment || candidate.hasEncodedParentSegment
    ) {
      return false;
    }
    if (base.kind === 'remote') {
      if (base.storage !== candidate.storage) {
        return false;
      }
      const basePath = base.containmentPath ?? '';
      const candidatePath = candidate.containmentPath ?? '';
      return candidatePath === basePath || candidatePath.startsWith(
        basePath === '' ? '/' : basePath + '/',
      );
    }
    const roots = (base.localPaths ?? [base.path]).map(canonicalLocalPath);
    const candidates = (candidate.localPaths ?? [candidate.path])
      .map(canonicalLocalPath);
    return candidates.every((path) => roots.some((rootPath) => {
      const remainder = relative(rootPath, path);
      return remainder === '' || (
        remainder !== '..' && !remainder.startsWith('..' + sep) &&
        !isAbsolute(remainder)
      );
    }));
  } catch {
    return false;
  }
}

export function storageLocationsOverlap(
  left: string | URL,
  right: string | URL,
): boolean {
  const normalizedLeft = normalizeStorageLocation(left);
  const normalizedRight = normalizeStorageLocation(right);
  if (
    normalizedLeft && normalizedRight &&
    normalizedLeft.kind === normalizedRight.kind &&
    (normalizedLeft.hasEncodedParentSegment ||
      normalizedRight.hasEncodedParentSegment)
  ) {
    return normalizedLeft.kind === 'local' ||
      normalizedLeft.storage === normalizedRight.storage;
  }
  return isStorageLocationWithin(left, right) ||
    isStorageLocationWithin(right, left);
}

export interface StorageLocationPrefix {
  readonly key: string;
  readonly isRoot: boolean;
}

export function storageLocationPrefixEntries(
  location: string | URL,
): readonly StorageLocationPrefix[] | undefined {
  const normalized = normalizeStorageLocation(location);
  if (
    normalized?.kind !== 'remote' || normalized.indexOrigins === undefined ||
    normalized.hasEncodedParentSegment
  ) {
    return;
  }
  const path = normalized.containmentPath ?? '';
  const prefixes = new Map<string, boolean>();
  for (const origin of normalized.indexOrigins) {
    const root = origin + path;
    const values = new Set<string>([origin]);
    for (let index = 0; index < path.length; index += 1) {
      if (path[index] === '/') {
        values.add(origin + path.slice(0, index));
      }
    }
    values.add(root);
    for (const value of values) {
      prefixes.set(value, (prefixes.get(value) ?? false) || value === root);
    }
  }
  return [...prefixes].map(([key, isRoot]) => ({ key, isRoot }));
}

export function storageLocationLookupKeys(
  location: string | URL,
): readonly string[] {
  const normalized = normalizeStorageLocation(location);
  if (!normalized) {
    return [String(location)];
  }
  if (normalized.kind === 'local') {
    return [...new Set((normalized.localPaths ?? [normalized.path]).map(
      (path) => pathToFileURL(path).href,
    ))];
  }
  return (normalized.indexOrigins ?? [normalized.canonicalOrigin ?? ''])
    .filter(Boolean)
    .map((origin) => origin + normalized.path);
}

function localPathCandidates(
  location: string,
): readonly string[] | undefined {
  if (fileScheme.test(location)) {
    const literal = literalHadoopPath(location);
    if (literal !== undefined) {
      let decoded: string | undefined;
      try {
        decoded = fileURLToPath(location);
      } catch {
        decoded = undefined;
      }
      return decoded && resolve(decoded) !== resolve(literal)
        ? [resolve(literal), resolve(decoded)]
        : [resolve(literal)];
    }
    try {
      return [resolve(fileURLToPath(location))];
    } catch {
      return;
    }
  }
  if (isAbsolute(location)) {
    return [resolve(location)];
  }
}

function canonicalLocalPath(location: string): string {
  let candidate = resolve(location);
  const suffix: string[] = [];
  for (;;) {
    try {
      return resolve(realpathSync(candidate), ...suffix);
    } catch (error) {
      const code = typeof error === 'object' && error !== null &&
          'code' in error
        ? error.code
        : undefined;
      if (code !== 'ENOENT' && code !== 'ENOTDIR') {
        throw error;
      }
      const parent = dirname(candidate);
      if (parent === candidate) {
        return resolve(location);
      }
      suffix.unshift(basename(candidate));
      candidate = parent;
    }
  }
}


