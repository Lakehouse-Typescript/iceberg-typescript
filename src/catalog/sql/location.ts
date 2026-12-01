import { createHash } from 'node:crypto';
import { METADATA_PATH } from '../../table/properties.js';
import { IcebergError } from '../../errors.js';
import { isAbsolute, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  isAzureLocation,
  parseAzureLocation,
} from '../../io/azure/location.js';
import { resolveWriteRoot } from '../../io/data-location.js';
import {
  hasLocationScheme,
  literalHadoopPath,
  localFileLocation,
} from '../../metadata/location.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { TableIdentifier } from '../types.js';

export function isRemoteMetastorePath(location: string): boolean {
  return !isAbsolute(location) &&
    hasLocationScheme(location) && !/^file:/i.test(location);
}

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

export function metastoreDirectory(
  location: string | URL,
  remote: boolean,
): string {
  const path = location instanceof URL ? location.href : location;
  if (isRemoteMetastorePath(path)) {
    if (!remote) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'A non-local catalog location requires a writable fileIO',
      );
    }
    const url = new URL(path);
    const authorityIsValid = isAzureLocation(path)
      ? parseAzureLocation(path) !== undefined
      : !url.username;
    if (
      !url.host ||
      !authorityIsValid ||
      url.password ||
      url.search ||
      url.hash
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid catalog storage location',
      );
    }
    return path.replace(/\/+$/, '');
  }
  return /^file:/i.test(path)
    ? resolve(literalHadoopPath(path) ?? fileURLToPath(path))
    : resolve(path);
}

export function metastoreLocation(
  directory: string,
  ...parts: string[]
): string {
  return isRemoteMetastorePath(directory)
    ? [directory, ...parts.map((part) => encodeURIComponent(part))].join('/')
    : localFileLocation(join(directory, ...parts));
}

export function metastoreObjectLocation(
  warehouse: string,
  id: TableIdentifier,
  remote: boolean,
  location?: string | URL,
  prefix?: string,
): string {
  if (location !== undefined) {
    return metastoreLocation(metastoreDirectory(location, remote));
  }
  const parts = prefix === undefined ? id.namespace : [prefix, ...id.namespace];
  return metastoreLocation(warehouse, ...parts, id.name);
}

export function metastoreMetadataRoot(
  state: Pick<TableMetadata, 'location' | 'properties'>,
  remote: boolean,
): string {
  return metastoreDirectory(
    resolveWriteRoot(
      state.location,
      state.properties?.[METADATA_PATH] ?? 'metadata',
    ),
    remote,
  );
}
