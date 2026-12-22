import type { DatabaseSync } from 'node:sqlite';
import type { FileIO } from '../../../../io/files/file-io.js';
import { string } from '../../../../metadata/index.js';
import { readTableMetadata } from '../../../../table/local/metadata-cache.js';
import type { CatalogNamespaceLocation, Namespace } from '../../../types.js';
import {
  assertNamespaceLocationAgainstTable,
  assertNamespaceLocationAvailable,
  namespaceStorageLocation,
} from '../../locations/namespace-boundary.js';

export async function assertSQLiteNamespaceLocation(options: {
  db: DatabaseSync;
  io: FileIO;
  warehouse: string;
  catalog: string;
  remote: boolean;
  typedRecords: boolean;
  existing: readonly CatalogNamespaceLocation[];
  namespace: Namespace;
  location: string | undefined;
  signal: AbortSignal | undefined;
}): Promise<void> {
  const {
    db,
    io,
    warehouse,
    catalog,
    remote,
    typedRecords,
    existing,
    namespace,
    location,
    signal,
  } = options;
  const root = namespaceStorageLocation(warehouse, namespace, location, remote);
  assertNamespaceLocationAvailable(
    namespace,
    root,
    existing,
    warehouse,
    remote,
  );
  const typeFilter = typedRecords
    ? " AND (t.iceberg_type = 'TABLE' OR t.iceberg_type IS NULL)"
    : '';
  const tables = db
    .prepare(
      'SELECT t.table_namespace, t.metadata_location, ' +
        'locations.metadata_location AS indexed_metadata_location, ' +
        'locations.table_location FROM iceberg_tables AS t LEFT JOIN ' +
        'iceberg_catalog_table_locations AS locations ON ' +
        'locations.catalog_name = t.catalog_name AND ' +
        'locations.table_namespace = t.table_namespace AND ' +
        'locations.table_name = t.table_name WHERE t.catalog_name = ?' +
        typeFilter,
    )
    .all(catalog);
  for (const row of tables) {
    signal?.throwIfAborted();
    const metadataLocation = string(row.metadata_location, 'metadata location');
    const tableLocation =
      row.indexed_metadata_location === metadataLocation &&
      typeof row.table_location === 'string'
        ? row.table_location
        : (await readTableMetadata(io, metadataLocation)).location;
    const tableNamespace = string(row.table_namespace, 'table namespace');
    assertNamespaceLocationAgainstTable(
      namespace,
      root,
      tableNamespace ? tableNamespace.split('.') : [],
      tableLocation,
    );
  }
  const reservations = db
    .prepare(
      'SELECT table_namespace, table_location FROM ' +
        'iceberg_catalog_table_location_reservations WHERE ' +
        'catalog_name = ? AND expires_at_ms > ?',
    )
    .all(catalog, Date.now());
  for (const row of reservations) {
    const tableNamespace = string(row.table_namespace, 'table namespace');
    assertNamespaceLocationAgainstTable(
      namespace,
      root,
      tableNamespace ? tableNamespace.split('.') : [],
      string(row.table_location, 'table location'),
    );
  }
  signal?.throwIfAborted();
}
