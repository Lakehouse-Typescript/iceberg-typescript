/** @module iceberg-typescript/sql */

export {
  PostgreSQLCatalog,
  PostgreSQLTransactionUnknownError,
} from '../catalog/sql/postgres/catalog.js';
export {
  SQLiteCatalog,
  SQLiteTransactionUnknownError,
} from '../catalog/sql/sqlite/catalog.js';
export type {
  CatalogTableLocation,
  ListTableLocationsOptions,
  ListTablesOptions,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../catalog/types.js';
export type {
  TableDropOptions,
  TablePurgeOptions,
} from '../catalog/sql/purge.js';
export type {
  PostgreSQLCatalogOptions,
  PostgreSQLClient,
  PostgreSQLCreateTableOptions,
  PostgreSQLPool,
  PostgreSQLTransaction,
  PostgreSQLViewCommitOptions,
  PostgreSQLViewResponse,
} from '../catalog/sql/postgres/catalog.js';
export type {
  SQLiteCatalogOptions,
  SQLiteCreateTableOptions,
  SQLiteTransaction,
  SQLiteViewCommitOptions,
  SQLiteViewResponse,
} from '../catalog/sql/sqlite/catalog.js';

export type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
} from '../catalog/sql/retention.js';
export type {
  MetastoreTableMetadataChange,
  MetastoreViewMetadataChange,
} from '../catalog/sql/types.js';

export type { LocalTable as LocalTableInstance }
  from '../table/local-table.js';
export { TablePurgeError } from '../catalog/sql/purge.js';
