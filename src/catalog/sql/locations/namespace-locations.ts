import { string } from '../../../metadata/index.js';
import type {
  CatalogNamespaceLocation,
  Namespace,
} from '../../types.js';
import { metastoreLocation } from './location.js';

export function namespaceLocationsFromNames({
  names,
  customLocations,
  warehouse,
  namespaceName,
  limit,
  signal,
}: {
  names: readonly string[];
  customLocations: ReadonlyMap<string, string>;
  warehouse: string;
  namespaceName(namespace: Namespace): string;
  limit?: number | undefined;
  signal?: AbortSignal | undefined;
}): CatalogNamespaceLocation[] {
  const namespaces = new Map<string, Namespace>();
  namespaceNames: for (const name of names) {
    signal?.throwIfAborted();
    if (!name) {
      continue;
    }
    const parts = name.split('.');
    for (let length = 1; length <= parts.length; length += 1) {
      const namespace = parts.slice(0, length);
      const key = namespaceName(namespace);
      if (!namespaces.has(key)) {
        namespaces.set(key, namespace);
        if (limit !== undefined && namespaces.size >= limit) {
          break namespaceNames;
        }
      }
    }
  }
  return Array.from(namespaces, ([key, namespace]) => ({
    namespace,
    location: customLocations.get(key) ?? metastoreLocation(
      warehouse,
      ...namespace,
    ),
  }));
}

export function namespaceLocationPropertiesFromRows(
  rows: readonly Record<string, unknown>[],
): CatalogNamespaceLocation[] {
  return rows.map((row) => ({
    namespace: string(row.namespace, 'namespace').split('.'),
    location: string(row.property_value, 'namespace location'),
  }));
}
