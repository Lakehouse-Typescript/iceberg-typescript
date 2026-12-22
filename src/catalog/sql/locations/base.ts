import { resolve, join, isAbsolute } from 'node:path';
import { pathToFileURL } from 'node:url';
import { METADATA_PATH } from '../../../table/properties.js';
import { catalogError } from '../../errors.js';
import { resolveWriteRoot } from '../../../io/locations/data-location.js';
import {
  normalizeStorageLocation,
} from '../../../io/locations/storage-location.js';
import {
  hasLocationScheme,
  localFileLocation,
} from '../../../metadata/location.js';
import type { TableMetadata } from '../../../metadata/index.js';
import type { TableIdentifier } from '../../types.js';

export const stagedTableLocationReservationLifetimeMs =
  6 * 60 * 60 * 1000;
export const unregisteredTableLocationReservationExpiresAtMs =
  Date.UTC(9999, 11, 31, 23, 59, 59, 999);

export function isRemoteMetastorePath(location: string): boolean {
  return !isAbsolute(location) &&
    hasLocationScheme(location) && !/^file:/i.test(location);
}

export function metastoreDirectory(
  location: string | URL,
  remote: boolean,
): string {
  const path = location instanceof URL ? location.href : location;
  const normalizedLocation = normalizeStorageLocation(path);
  if (normalizedLocation?.hasEncodedParentSegment) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid catalog storage location',
    );
  }
  if (isRemoteMetastorePath(path)) {
    if (!remote) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'A non-local catalog location requires a writable fileIO',
      );
    }
    let url: URL;
    try {
      url = new URL(path);
    } catch (cause) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid catalog storage location', { cause },
      );
    }
    if (
      normalizedLocation?.kind !== 'remote' ||
      (!normalizedLocation.storage.startsWith('azure:') && url.username) ||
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
  if (/^file:/iu.test(path)) {
    if (
      normalizedLocation?.kind !== 'local' ||
      normalizedLocation.localPaths[0] === undefined
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid catalog storage location',
      );
    }
    return resolve(normalizedLocation.localPaths[0]);
  }
  return resolve(path);
}

export function metastoreLocation(
  directory: string,
  ...parts: string[]
): string {
  if (isRemoteMetastorePath(directory)) {
    return [directory, ...parts.map((part) => encodeURIComponent(part))]
      .join('/');
  }
  const path = join(directory, ...parts);
  // A literal percent in an identifier must retain its filesystem identity.
  return path.includes('%')
    ? pathToFileURL(path).href : localFileLocation(path);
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
