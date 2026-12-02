import { resolve, join, isAbsolute } from 'node:path';
import { fileURLToPath } from 'node:url';
import { METADATA_PATH } from '../../table/properties.js';
import { catalogError } from '../errors.js';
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

export const stagedTableLocationReservationLifetimeMs =
  24 * 60 * 60 * 1000;

export function isRemoteMetastorePath(location: string): boolean {
  return !isAbsolute(location) &&
    hasLocationScheme(location) && !/^file:/i.test(location);
}

export function metastoreDirectory(
  location: string | URL,
  remote: boolean,
): string {
  const path = location instanceof URL ? location.href : location;
  if (isRemoteMetastorePath(path)) {
    if (!remote) {
      throw catalogError(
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
      throw catalogError(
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
