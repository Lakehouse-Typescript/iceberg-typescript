import { realpathSync } from 'node:fs';
import {
  basename,
  dirname,
  isAbsolute,
  parse,
  relative,
  resolve,
  sep,
} from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { literalHadoopPath } from '../../metadata/location.js';
import { requiredValue } from '../../required-value.js';
import {
  hasEncodedParentSegment,
  normalizeRemoteStorageLocation,
} from './storage-location-remote.js';

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;
const fileScheme = /^file:/iu;
const normalizedLocationCache = new Map<
  string,
  NormalizedStorageLocation | null
>();
const normalizedLocationCacheLimit = 4_096;

export interface StorageLocationPathCache {
  readonly paths: Map<string, string>;
  readonly maximumEntries?: number;
}

export function createStorageLocationPathCache(
  maximumEntries = 32_768,
): StorageLocationPathCache {
  return { paths: new Map<string, string>(), maximumEntries };
}

interface NormalizedStorageLocationBase {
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
  /** Decoded alternative for a single-slash file URI. */
  readonly localFallbackPath?: string;
  /** Encoded parent segments that could escape the local or object root. */
  readonly hasEncodedParentSegment: boolean;
}

type LocalStorageLocation = NormalizedStorageLocationBase & {
  readonly kind: 'local';
  readonly localPaths: readonly string[];
};

type RemoteStorageLocation = NormalizedStorageLocationBase & {
  readonly kind: 'remote';
  readonly containmentPath: string;
  readonly canonicalOrigin: string;
  readonly indexOrigins: readonly string[];
};

export type NormalizedStorageLocation =
  | LocalStorageLocation
  | RemoteStorageLocation;

export function normalizeStorageLocation(
  input: string | URL,
): NormalizedStorageLocation | undefined {
  let source: string;
  if (input instanceof URL && input.protocol === 'file:') {
    try {
      // URL objects carry standard URI encoding. Metadata strings use Hadoop
      // path semantics, where percent signs are literal.
      source = fileURLToPath(input);
    } catch {
      return;
    }
  } else {
    source = input instanceof URL ? input.href : input;
  }
  const cacheable = input instanceof URL || isAbsolute(source) ||
    uriScheme.test(source);
  if (cacheable && normalizedLocationCache.has(source)) {
    const cached = normalizedLocationCache.get(source);
    normalizedLocationCache.delete(source);
    normalizedLocationCache.set(source, cached ?? null);
    return cached ? cloneNormalizedLocation(cached) : undefined;
  }
  const normalized = normalizeStorageLocationUncached(source);
  if (cacheable) {
    const cached = normalized
      ? freezeNormalizedLocation(normalized)
      : null;
    normalizedLocationCache.set(source, cached);
    while (normalizedLocationCache.size > normalizedLocationCacheLimit) {
      const oldest = requiredValue(
        normalizedLocationCache.keys().next().value,
        'Oldest normalized storage location cache key',
      );
      normalizedLocationCache.delete(oldest);
    }
  }
  return normalized;
}

function normalizeStorageLocationUncached(
  source: string,
): NormalizedStorageLocation | undefined {
  const localPaths = localPathCandidates(source);
  if (localPaths) {
    const primary = requiredValue(localPaths[0], 'Primary local storage path');
    const fallback = literalHadoopPath(source) ? localPaths[1] : undefined;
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
  pathCache?: StorageLocationPathCache,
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
  const identities = normalized.localPaths
    .map((path) => canonicalLocalPath(path, pathCache))
    .sort();
  return JSON.stringify(['local', ...new Set(identities)]);
}

/**
 * The literal path of a `file:` location and each successive
 * percent-decoding of it. Only ASCII escapes are decoded, which are the ones
 * that can spell `.`, `/`, or `\`.
 */
function fileLocationReadings(location: string): string[] {
  if (!/^file:/iu.test(location)) {
    return [];
  }
  const text = location.startsWith('file://')
    ? location.slice(location.indexOf('/', 'file://'.length))
    : location.slice('file:'.length);
  // A literal `.` or `..` is resolved by the filesystem, through symlinks,
  // so it cannot be checked by reading the text.
  if (!isAbsolute(text) || text.split('/').some((part) =>
    part === '.' || part === '..')) {
    return [];
  }
  const readings = [resolve(text)];
  let current = text;
  for (let pass = 0; pass < 8; pass += 1) {
    const next = current.replace(/%([0-7][\da-f])/giu, (_match, hex: string) =>
      String.fromCharCode(Number.parseInt(hex, 16)));
    if (next === current) {
      break;
    }
    readings.push(resolve(next));
    current = next;
  }
  return readings;
}

export function isStorageLocationWithin(
  root: string | URL,
  location: string | URL,
  pathCache?: StorageLocationPathCache,
): boolean {
  try {
    const base = normalizeStorageLocation(root);
    const candidate = normalizeStorageLocation(location);
    // A Hadoop-style data path keeps partition values encoded
    // (`tenant=..%2Fx`). It stays where it is only if every way a reader
    // could decode it stays inside the root.
    const readings = base?.kind === 'local' && candidate?.kind === 'local' &&
      !base.hasEncodedParentSegment && candidate.hasEncodedParentSegment
      ? fileLocationReadings(String(location))
      : [];
    if (
      !base || !candidate || base.kind !== candidate.kind ||
      base.hasEncodedParentSegment ||
      (candidate.hasEncodedParentSegment && !readings.length)
    ) {
      return false;
    }
    if (base.kind === 'remote' && candidate.kind === 'remote') {
      if (base.storage !== candidate.storage) {
        return false;
      }
      const basePath = base.containmentPath;
      const candidatePath = candidate.containmentPath;
      return candidatePath === basePath || candidatePath.startsWith(
        basePath === '' ? '/' : basePath + '/',
      );
    }
    if (base.kind !== 'local' || candidate.kind !== 'local') {
      return false;
    }
    const roots = base.localPaths.map((path) =>
      canonicalLocalPath(path, pathCache)
    );
    const candidates = [...candidate.localPaths, ...readings]
      .map((path) => canonicalLocalPath(path, pathCache));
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

/**
 * Overlap of a local `file:` path whose text decodes to a `..` segment with
 * a plain local location: they overlap if any reading of the encoded path
 * does. Undefined when the readings cannot be listed.
 */
function encodedLocalOverlap(
  encoded: string | URL,
  normalizedEncoded: NormalizedStorageLocation | undefined,
  plain: string | URL,
  normalizedPlain: NormalizedStorageLocation | undefined,
  pathCache?: StorageLocationPathCache,
): boolean | undefined {
  if (
    normalizedEncoded?.kind !== 'local' || normalizedPlain?.kind !== 'local' ||
    !normalizedEncoded.hasEncodedParentSegment ||
    normalizedPlain.hasEncodedParentSegment
  ) {
    return undefined;
  }
  const readings = fileLocationReadings(String(encoded));
  if (!readings.length) {
    return undefined;
  }
  return [...normalizedEncoded.localPaths, ...readings].some((path) =>
    isStorageLocationWithin(plain, path, pathCache) ||
    isStorageLocationWithin(path, plain, pathCache));
}

export function storageLocationsOverlap(
  left: string | URL,
  right: string | URL,
  pathCache?: StorageLocationPathCache,
): boolean {
  const normalizedLeft = normalizeStorageLocation(left);
  const normalizedRight = normalizeStorageLocation(right);
  const precise = encodedLocalOverlap(
    left, normalizedLeft, right, normalizedRight, pathCache,
  ) ?? encodedLocalOverlap(
    right, normalizedRight, left, normalizedLeft, pathCache,
  );
  if (precise !== undefined) {
    return precise;
  }
  if (
    normalizedLeft && normalizedRight &&
    normalizedLeft.kind === normalizedRight.kind &&
    (normalizedLeft.hasEncodedParentSegment ||
      normalizedRight.hasEncodedParentSegment)
  ) {
    return normalizedLeft.kind === 'local' ||
      normalizedLeft.storage === normalizedRight.storage;
  }
  return isStorageLocationWithin(left, right, pathCache) ||
    isStorageLocationWithin(right, left, pathCache);
}

function cloneNormalizedLocation(
  location: NormalizedStorageLocation,
): NormalizedStorageLocation {
  return {
    ...location,
    ...(location.indexOrigins && {
      indexOrigins: [...location.indexOrigins],
    }),
    ...(location.localPaths && { localPaths: [...location.localPaths] }),
  };
}

function freezeNormalizedLocation(
  location: NormalizedStorageLocation,
): NormalizedStorageLocation {
  const frozen = cloneNormalizedLocation(location);
  if (frozen.indexOrigins) {
    Object.freeze(frozen.indexOrigins);
  }
  if (frozen.localPaths) {
    Object.freeze(frozen.localPaths);
  }
  return Object.freeze(frozen);
}

export interface StorageLocationPrefix {
  readonly key: string;
  readonly isRoot: boolean;
}

export function storageLocationPrefixEntries(
  location: string | URL,
  pathCache?: StorageLocationPathCache,
): readonly StorageLocationPrefix[] | undefined {
  const normalized = normalizeStorageLocation(location);
  if (
    !normalized || normalized.hasEncodedParentSegment
  ) {
    return;
  }
  const prefixes = new Map<string, boolean>();
  if (normalized.kind === 'remote') {
    const path = normalized.containmentPath;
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
  } else if (
    !addLocalStorageLocationPrefixes(
      prefixes,
      normalized.localPaths,
      pathCache,
    )
  ) {
    return;
  }
  return [...prefixes].map(([key, isRoot]) => ({ key, isRoot }));
}

function addLocalStorageLocationPrefixes(
  prefixes: Map<string, boolean>,
  paths: readonly string[],
  pathCache?: StorageLocationPathCache,
): boolean {
  for (const path of paths) {
    try {
      const canonicalPath = canonicalLocalPath(path, pathCache);
      const localRoot = parse(canonicalPath).root;
      const storage = 'local:' + localRoot.replace(/[\\/]+$/u, '');
      const relativePath = relative(localRoot, canonicalPath);
      const rootedPath = relativePath
        ? '/' + relativePath.split(sep).join('/')
        : '';
      const root = storage + rootedPath;
      const values = new Set<string>([storage]);
      for (let index = 0; index < rootedPath.length; index += 1) {
        if (rootedPath[index] === '/') {
          values.add(storage + rootedPath.slice(0, index));
        }
      }
      values.add(root);
      for (const value of values) {
        prefixes.set(value, (prefixes.get(value) ?? false) || value === root);
      }
    } catch {
      return false;
    }
  }
  return true;
}

export function storageLocationLookupKeys(
  location: string | URL,
): readonly string[] {
  const normalized = normalizeStorageLocation(location);
  if (!normalized) {
    return [String(location)];
  }
  if (normalized.kind === 'local') {
    return [...new Set(normalized.localPaths.map(
      (path) => pathToFileURL(path).href,
    ))];
  }
  return normalized.indexOrigins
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
      // Hadoop paths may contain literal encoded separators, which a file
      // URL cannot decode. Preserve those characters for local I/O.
      if (/^file:\/\/\//iu.test(location)) {
        const literal = literalHadoopPath('file:' + location.slice(7));
        if (literal !== undefined) {
          return [resolve(literal)];
        }
      }
      return;
    }
  }
  if (isAbsolute(location)) {
    return [resolve(location)];
  }
}

function canonicalLocalPath(
  location: string,
  pathCache?: StorageLocationPathCache,
): string {
  const resolved = resolve(location);
  const cached = pathCache?.paths.get(resolved);
  if (cached !== undefined) {
    pathCache?.paths.delete(resolved);
    pathCache?.paths.set(resolved, cached);
    return cached;
  }
  let candidate = resolved;
  const root = parse(resolved).root;
  const suffix: string[] = [];
  while (candidate !== root) {
    try {
      const canonical = resolve(realpathSync(candidate), ...suffix);
      cacheCanonicalPath(pathCache, resolved, canonical);
      return canonical;
    } catch (error) {
      const code = typeof error === 'object' && error !== null &&
          'code' in error
        ? error.code
        : undefined;
      if (code !== 'ENOENT' && code !== 'ENOTDIR') {
        throw error;
      }
      const parent = dirname(candidate);
      suffix.unshift(basename(candidate));
      candidate = parent;
    }
  }
  const canonical = resolve(realpathSync(root), ...suffix);
  cacheCanonicalPath(pathCache, resolved, canonical);
  return canonical;
}

function cacheCanonicalPath(
  pathCache: StorageLocationPathCache | undefined,
  path: string,
  canonical: string,
): void {
  if (!pathCache) {
    return;
  }
  pathCache.paths.set(path, canonical);
  const maximumEntries = pathCache.maximumEntries ?? 32_768;
  while (pathCache.paths.size > maximumEntries) {
    const oldest = requiredValue(
      pathCache.paths.keys().next().value,
      'Oldest canonical path cache key',
    );
    pathCache.paths.delete(oldest);
  }
}


