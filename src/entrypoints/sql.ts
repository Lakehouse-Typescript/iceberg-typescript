/** @module iceberg-typescript/catalog-sql */

export {
  PostgreSQLCatalog,
  PostgreSQLTransactionUnknownError,
} from '../catalog/sql/postgres/catalog/index.js';
export { PostgreSQLRestScanPlanStore }
  from '../catalog/sql/postgres/scan/plan-store.js';
export { PostgreSQLRestAuthorizationStore }
  from '../catalog/sql/postgres/authorization/authorization.js';
export { PostgreSQLRestAuthorizationAuditStore }
  from '../catalog/sql/postgres/authorization/audit.js';
export { PostgreSQLCatalogRegistry }
  from '../catalog/sql/postgres/catalog/registry.js';
export {
  SQLiteCatalog,
  SQLiteTransactionUnknownError,
} from '../catalog/sql/sqlite/catalog/index.js';
export { SQLiteRestAuthorizationStore }
  from '../catalog/sql/sqlite/authorization/authorization.js';
export { SQLiteRestAuthorizationAuditStore }
  from '../catalog/sql/sqlite/authorization/audit.js';
export { SQLiteCatalogRegistry }
  from '../catalog/sql/sqlite/catalog/registry.js';
export type { SQLiteRestAuthorizationStoreOptions }
  from '../catalog/sql/sqlite/authorization/authorization.js';
export type { SQLiteRestAuthorizationAuditStoreOptions }
  from '../catalog/sql/sqlite/authorization/audit.js';
export { SQLiteRestScanPlanStore }
  from '../catalog/sql/sqlite/scan/plan-store.js';
export type { SQLiteRestScanPlanStoreOptions }
  from '../catalog/sql/sqlite/scan/plan-store.js';
export type { SQLiteCatalogRegistryOptions }
  from '../catalog/sql/sqlite/catalog/registry.js';
export type {
  CatalogListOptions,
  CatalogNamespaceLocation,
  CatalogOperationOptions,
  CatalogTabularType,
  CatalogTableLocation,
  DeletedCatalogTabular,
  DeletedCatalogTabularPage,
  DeletedCatalogTabularPurgeResult,
  ListTableLocationsOptions,
  ListTablesOptions,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
  TableRegistrationOptions,
  TableRenameOptions,
  TableStoragePlacement,
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../catalog/types.js';
export type { CatalogPageRequest }
  from '../catalog/sql/pagination/page-token.js';
export type {
  Catalog,
  CatalogCreateTableOptions,
  CatalogScan,
  CatalogScanOptions,
  CatalogView,
  CatalogTable,
  CatalogTransaction,
  CatalogTransactionTable,
  DropTableOptions,
  PartitionSpecUpdateOptions,
  ReadableCatalogTable,
  RegisterableCatalog,
  RegisterableViewCatalog,
  RenamableViewCatalog,
  SupportsNamespaces,
  TableCatalog,
  TableReaderCatalog,
  TableMetadataUpdates,
  TableWrites,
  TransactionalCatalog,
  UnregisterableCatalog,
  ViewCatalog,
} from '../catalog/api.js';
export {
  isRegisterableCatalog, isRegisterableViewCatalog, isRenamableViewCatalog,
  isTransactionalCatalog, isUnregisterableCatalog,
} from '../catalog/capabilities.js';
export type {
  CatalogTask,
  CatalogTaskPage,
  CatalogTaskPageOptions,
  CatalogTaskQueue,
  CatalogTaskQueueStats,
  CatalogTaskQueueStatsOptions,
  CatalogTaskStatus,
  CatalogTaskTypeStats,
  EnqueueCatalogTask,
} from '../catalog/sql/tasks/index.js';
export type {
  CatalogApplicableMaintenancePolicy,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyContent,
  CatalogMaintenancePolicyPage,
  CatalogMaintenancePolicyPageOptions,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyStore,
  CatalogMaintenancePolicyType,
  CatalogMaintenancePolicyValue,
} from '../catalog/sql/maintenance/policies.js';
export type {
  CatalogMaintenanceChange,
  CatalogMaintenanceChangePage,
  CatalogMaintenanceChangePageOptions,
  CatalogMaintenanceChangeStore,
} from '../catalog/sql/maintenance/changes.js';
export type {
  CatalogChangeEvent,
  CatalogChangeEventPage,
  CatalogChangeEventPageOptions,
  CatalogChangeEventStore,
  CatalogChangeEventType,
  CatalogChangeEventPrincipal,
  CatalogChangeEventRequest,
} from '../catalog/sql/events/events.js';
export { defaultCatalogChangeEventPageSize }
  from '../catalog/sql/events/events.js';
export { runWithCatalogChangeEventContext }
  from '../catalog/sql/events/context.js';
export type { CatalogChangeEventContext }
  from '../catalog/sql/events/context.js';
export {
  defaultMaintenanceIntervalMs,
  defaultMaintenancePolicyPageSize,
  defaultOrphanFileAgeMs,
  defaultSnapshotExpirationAgeMs,
  minimumMaintenanceIntervalMs,
  minimumSafeMaintenanceAgeMs,
  normalizeMaintenancePolicyContent,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
} from '../catalog/sql/maintenance/policies.js';
export type {
  TableDropOptions,
  TablePurgeOptions,
} from '../catalog/sql/maintenance/purge.js';
export type {
  CreateIcebergCatalogProject,
  CreateIcebergCatalogWarehouse,
  IcebergCatalogProject,
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
  IcebergCatalogWarehouseStatus,
} from '../catalog/sql/catalog/registry.js';
export type {
  PostgreSQLCatalogOptions,
  PostgreSQLClient,
  PostgreSQLCreateTableOptions,
  PostgreSQLPool,
  PostgreSQLTransaction,
  PostgreSQLViewCommitOptions,
  PostgreSQLViewResponse,
} from '../catalog/sql/postgres/catalog/index.js';
export type {
  SQLiteCatalogOptions,
  SQLiteCreateTableOptions,
  SQLiteTransaction,
  SQLiteViewCommitOptions,
  SQLiteViewResponse,
} from '../catalog/sql/sqlite/catalog/index.js';

export type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
} from '../catalog/sql/maintenance/retention.js';
export type { MetadataHistoryChange }
  from '../catalog/sql/maintenance/retention.js';
export { metadataReferences }
  from '../catalog/sql/maintenance/retention.js';
export type { StorageLocationPathCache }
  from '../io/locations/storage-location.js';
export type { LocalTableCommitStore, LocalTableVersion }
  from '../table/setup.js';
export { metadataCodec } from '../table/local/metadata.js';
export type {
  MetastoreTableMetadataChange,
  MetastoreTableMetadataCheck,
  MetastoreTableMetadataTransactionEntry,
  MetastoreViewMetadataChange,
} from '../catalog/sql/types.js';

export type { LocalTable as LocalTableInstance }
  from '../table/local-table.js';
export { TablePurgeError } from '../catalog/sql/maintenance/purge.js';
