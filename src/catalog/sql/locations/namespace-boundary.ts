import { catalogError } from '../../errors.js';
import type { CatalogNamespaceLocation, Namespace } from '../../types.js';
import {
  locationsOverlap,
  metastoreDirectory,
  metastoreLocation,
} from './location.js';
import type { StorageLocationPathCache } from './location.js';
import {
  normalizeStorageLocation,
} from '../../../io/locations/storage-location.js';

/**
 * Returns namespace-name prefixes whose default locations could overlap a
 * remote table location. `undefined` means callers must keep the full scan.
 */
export function namespaceLocationPrefixesForRemotePath(
  location: string,
  warehouse: string,
  remote: boolean,
): readonly string[] | undefined {
  if (!remote) {
    return;
  }
  const tableLocation = normalizeStorageLocation(location);
  const warehouseLocation = normalizeStorageLocation(warehouse);
  if (
    tableLocation?.kind !== 'remote' ||
    warehouseLocation?.kind !== 'remote' ||
    tableLocation.storage !== warehouseLocation.storage ||
    tableLocation.hasEncodedParentSegment ||
    warehouseLocation.hasEncodedParentSegment
  ) {
    return;
  }
  const warehousePath = warehouseLocation.containmentPath;
  const tablePath = tableLocation.containmentPath;
  const warehousePrefix = warehousePath ? `${warehousePath}/` : '/';
  if (!tablePath.startsWith(warehousePrefix)) {
    return;
  }
  const relativePath = tablePath.slice(warehousePrefix.length);
  if (!relativePath) {
    return;
  }
  const parts: string[] = [];
  for (const encodedPart of relativePath.split('/')) {
    let part: string;
    try {
      part = decodeURIComponent(encodedPart);
    } catch {
      return;
    }
    if (
      !part || part === '.' || part === '..' ||
      /[./\\\0]/u.test(part) || encodeURIComponent(part) !== encodedPart
    ) {
      return;
    }
    parts.push(part);
  }
  return parts.map((_part, index) => parts.slice(0, index + 1).join('.'));
}

export function assertTableLocationDoesNotOverlapOtherNamespaces(
  location: string,
  namespace: Namespace,
  namespaceLocations: readonly CatalogNamespaceLocation[],
  warehouse: string,
  remote: boolean,
  code: 'INVALID_ARGUMENT' | 'INVALID_METADATA',
  pathCache?: StorageLocationPathCache,
): void {
  for (const entry of namespaceLocations) {
    if (isNamespaceAncestor(entry.namespace, namespace)) {
      continue;
    }
    const root = metastoreDirectory(
      entry.location ??
        metastoreLocation(warehouse, ...entry.namespace),
      remote,
    );
    if (locationsOverlap(location, root, pathCache)) {
      throw catalogError(
        code,
        'Table locations must not overlap another namespace location',
      );
    }
  }
}

function isNamespaceAncestor(
  candidate: Namespace,
  namespace: Namespace,
): boolean {
  return candidate.length <= namespace.length &&
    candidate.every((part, index) => part === namespace[index]);
}
