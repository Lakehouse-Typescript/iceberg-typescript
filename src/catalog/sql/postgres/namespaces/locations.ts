import { awaitWithSignal } from '../../../../runtime/abort.js';
import { string } from '../../../../metadata/index.js';
import {
  namespaceLocationPrefixesForRemotePath,
} from '../../locations/namespace-boundary.js';
import { metastoreLocation } from '../../locations/location.js';
import { functionRelation } from '../../catalog/function.js';
import type {
  CatalogNamespaceLocation,
  Namespace,
} from '../../../types.js';
import type { PostgreSQLPool } from '../database.js';
import { namespaceDescendantPattern, namespaceName } from '../database.js';

interface NamespaceLocationCatalog {
  pool: PostgreSQLPool;
  name: string;
  warehouse: string;
  storageConfigured: boolean;
  hasFunctionRelation(): Promise<boolean>;
  listNamespaces(limit?: number): Promise<string[]>;
}

interface NamespaceLocationOptions {
  signal?: AbortSignal | undefined;
  limit?: number | undefined;
  overlapLocation?: string | undefined;
}

type NamespaceRelation = readonly [string, string, string];

export async function listPostgreSQLNamespaceLocations(
  catalog: NamespaceLocationCatalog,
  { signal, limit, overlapLocation }: NamespaceLocationOptions,
): Promise<CatalogNamespaceLocation[]> {
  signal?.throwIfAborted();
  if (overlapLocation !== undefined) {
    const prefixes = namespaceLocationPrefixesForRemotePath(
      overlapLocation,
      catalog.warehouse,
      catalog.storageConfigured,
    );
    if (prefixes !== undefined) {
      return listNamespaceLocationsForPrefixes(
        catalog,
        prefixes,
        { signal, limit },
      );
    }
  }
  const names = await awaitWithSignal(catalog.listNamespaces(limit), signal);
  if (!names.length) {
    return [];
  }
  const { rows } = await awaitWithSignal(catalog.pool.query(
    'SELECT namespace, property_value FROM ' +
      'iceberg_namespace_properties WHERE catalog_name = $1 ' +
      "AND property_key = 'location'",
    [catalog.name],
  ), signal);
  const locations = new Map(rows.map((row) => [
    string(row.namespace, 'namespace'),
    string(row.property_value, 'namespace location'),
  ]));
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
    location: locations.get(key) ?? metastoreLocation(
      catalog.warehouse,
      ...namespace,
    ),
  }));
}

async function listNamespaceLocationsForPrefixes(
  catalog: NamespaceLocationCatalog,
  prefixes: readonly string[],
  { signal, limit }: Pick<NamespaceLocationOptions, 'signal' | 'limit'>,
): Promise<CatalogNamespaceLocation[]> {
  const functions = await catalog.hasFunctionRelation();
  const values: unknown[] = [catalog.name];
  const matchingPrefixes = prefixes.map((prefix) => {
    const nameParameter = values.length + 1;
    const patternParameter = nameParameter + 1;
    values.push(prefix, namespaceDescendantPattern(`${prefix}.`));
    const relations: readonly NamespaceRelation[] = [
      ['iceberg_tables', 'table_namespace', 'item'],
      ['iceberg_catalog_deleted_tabulars', 'table_namespace', 'deleted'],
      ['iceberg_namespace_properties', 'namespace', 'properties'],
      ...(functions
        ? [namespaceRelation(
          functionRelation, 'table_namespace', 'function_item',
        )]
        : []),
    ];
    return 'SELECT $' + nameParameter + '::text AS namespace WHERE ' +
      relations.map(([relation, column, alias]) =>
        'EXISTS (SELECT 1 FROM ' + relation + ' AS ' + alias + ' WHERE ' +
          alias + '.catalog_name = $1 AND (' +
          alias + '.' + column + ' = $' + nameParameter + ' OR ' +
          alias + '.' + column + ' LIKE $' + patternParameter +
          " ESCAPE '!'))"
      ).join(' OR ');
  });
  const query =
    'WITH matching_prefixes AS (' + matchingPrefixes.join(' UNION ALL ') +
    '), custom_locations AS (' +
      'SELECT namespace, property_value FROM ' +
      'iceberg_namespace_properties WHERE catalog_name = $1 AND ' +
      "property_key = 'location'" +
    ') ' +
    'SELECT namespace, property_value FROM (' +
      'SELECT namespace, NULL::text AS property_value ' +
      'FROM matching_prefixes UNION ALL ' +
      'SELECT namespace, property_value FROM custom_locations' +
    ') AS locations ORDER BY namespace' +
    (limit === undefined ? '' : ' LIMIT $' + (values.length + 1));
  if (limit !== undefined) {
    values.push(limit);
  }
  const { rows } = await awaitWithSignal(
    catalog.pool.query(query, values), signal,
  );
  signal?.throwIfAborted();
  const namespaceLocations = new Map<string, Namespace>();
  const customLocations = new Map<string, string>();
  for (const row of rows) {
    const key = string(row.namespace, 'namespace');
    if (!key) {
      continue;
    }
    namespaceLocations.set(key, key.split('.'));
    if (row.property_value !== null) {
      customLocations.set(
        key,
        string(row.property_value, 'namespace location'),
      );
    }
  }
  return Array.from(namespaceLocations, ([key, namespace]) => ({
    namespace,
    location: customLocations.get(key) ?? metastoreLocation(
      catalog.warehouse,
      ...namespace,
    ),
  }));
}

function namespaceRelation(
  relation: string,
  column: string,
  alias: string,
): NamespaceRelation {
  return [relation, column, alias];
}
