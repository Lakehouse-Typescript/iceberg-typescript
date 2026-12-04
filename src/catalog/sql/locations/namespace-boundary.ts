import { catalogError } from '../../errors.js';
import type { CatalogNamespaceLocation, Namespace } from '../../types.js';
import {
  locationsOverlap,
  metastoreDirectory,
  metastoreLocation,
} from './location.js';
import type { StorageLocationPathCache } from './location.js';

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
