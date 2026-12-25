import { catalogError, getIcebergErrorCode } from '../../errors.js';
import type { CatalogNamespaceLocation, Namespace } from '../../types.js';
import {
  createStorageLocationPathCache,
  locationsOverlap,
  isLocationStrictlyWithinRoot,
  isSameLocation,
  metastoreDirectory,
  metastoreLocation,
} from './location.js';
import type { StorageLocationPathCache } from './location.js';
import {
  normalizeStorageLocation,
} from '../../../io/locations/storage-location.js';

export function namespaceStorageLocation(
  warehouse: string,
  namespace: Namespace,
  location: string | undefined,
  remote: boolean,
  pathCache?: StorageLocationPathCache,
): string {
  const root = metastoreDirectory(
    location ?? metastoreLocation(warehouse, ...namespace), remote,
  );
  // Check the URI representation as well, including encoded navigation names.
  metastoreDirectory(metastoreLocation(root), remote);
  if (namespace.length === 0 ? !isSameLocation(warehouse, root, pathCache)
    : !isLocationStrictlyWithinRoot(warehouse, root, pathCache)) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Namespace locations must be inside the warehouse',
    );
  }
  return root;
}

export function assertNamespaceLocationAvailable(
  namespace: Namespace,
  root: string,
  existing: readonly CatalogNamespaceLocation[],
  warehouse: string,
  remote: boolean,
): void {
  // Limit alias reuse to this scan so later writes see symlink changes.
  const pathCache = createStorageLocationPathCache();
  for (const entry of existing) {
    if (sameNamespace(namespace, entry.namespace)) {
      continue;
    }
    const other = validNamespaceLocation(entry, warehouse, remote, pathCache);
    if (other === undefined || !locationsOverlap(root, other, pathCache)) {
      continue;
    }
    if (
      (isNamespaceAncestor(entry.namespace, namespace) &&
        isLocationStrictlyWithinRoot(other, root, pathCache)) ||
      (isNamespaceAncestor(namespace, entry.namespace) &&
        isLocationStrictlyWithinRoot(root, other, pathCache))
    ) {
      continue;
    }
    throw catalogError(
      'INVALID_ARGUMENT', 'Namespace locations must not overlap',
    );
  }
}

export function assertNamespaceLocationAgainstTable(
  namespace: Namespace,
  root: string,
  tableNamespace: Namespace,
  tableLocation: string,
): void {
  const belongs = isNamespaceAncestor(namespace, tableNamespace);
  const within = isLocationStrictlyWithinRoot(root, tableLocation);
  if (sameNamespace(namespace, tableNamespace) && !within ||
    locationsOverlap(root, tableLocation) && !(belongs && within)) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Namespace locations must not overlap other tables',
    );
  }
}

function validNamespaceLocation(
  entry: CatalogNamespaceLocation,
  warehouse: string,
  remote: boolean,
  pathCache?: StorageLocationPathCache,
): string | undefined {
  try {
    return namespaceStorageLocation(
      warehouse, entry.namespace, entry.location, remote, pathCache,
    );
  } catch (error) {
    // Invalid locations in older catalogs cannot reserve the whole warehouse.
    if (getIcebergErrorCode(error) !== 'INVALID_ARGUMENT') {
      throw error;
    }
  }
}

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
    const root = validNamespaceLocation(entry, warehouse, remote);
    if (root === undefined) {
      continue;
    }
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

function sameNamespace(left: Namespace, right: Namespace): boolean {
  return left.length === right.length && isNamespaceAncestor(left, right);
}
