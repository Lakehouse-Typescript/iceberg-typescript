/** @module iceberg-typescript/sql */

export {
  PostgreSQLCatalog,
  PostgreSQLTransactionUnknownError,
} from '../catalog/sql/postgres/catalog.js';
export { PostgreSQLRestScanPlanStore }
  from '../catalog/sql/postgres/rest-scan-plan-store.js';
export { PostgreSQLRestAuthorizationStore }
  from '../catalog/sql/postgres/authorization.js';
export { PostgreSQLRestAuthorizationAuditStore }
  from '../catalog/sql/postgres/authorization-audit.js';
export { PostgreSQLCatalogRegistry }
  from '../catalog/sql/postgres/registry.js';
export {
  SQLiteCatalog,
  SQLiteTransactionUnknownError,
} from '../catalog/sql/sqlite/catalog.js';
export { SQLiteRestAuthorizationStore }
  from '../catalog/sql/sqlite/authorization.js';
export { SQLiteRestAuthorizationAuditStore }
  from '../catalog/sql/sqlite/authorization-audit.js';
export { SQLiteCatalogRegistry }
  from '../catalog/sql/sqlite/registry.js';
export type { SQLiteRestAuthorizationStoreOptions }
  from '../catalog/sql/sqlite/authorization.js';
export type { SQLiteRestAuthorizationAuditStoreOptions }
  from '../catalog/sql/sqlite/authorization-audit.js';
export { SQLiteRestScanPlanStore }
  from '../catalog/sql/sqlite/rest-scan-plan-store.js';
export type { SQLiteRestScanPlanStoreOptions }
  from '../catalog/sql/sqlite/rest-scan-plan-store.js';
export type { SQLiteCatalogRegistryOptions }
  from '../catalog/sql/sqlite/registry.js';
export type {
  CatalogListOptions,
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
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../catalog/types.js';
export type {
  CatalogTask,
  CatalogTaskPage,
  CatalogTaskPageOptions,
  CatalogTaskQueue,
  CatalogTaskQueueStats,
  CatalogTaskStatus,
  CatalogTaskTypeStats,
  EnqueueCatalogTask,
} from '../catalog/sql/tasks.js';
export type {
  CatalogApplicableMaintenancePolicy,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyContent,
  CatalogMaintenancePolicyPage,
  CatalogMaintenancePolicyPageOptions,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyStore,
  CatalogMaintenancePolicyType,
} from '../catalog/sql/maintenance-policies.js';
export type {
  CatalogMaintenanceChange,
  CatalogMaintenanceChangePage,
  CatalogMaintenanceChangePageOptions,
  CatalogMaintenanceChangeStore,
} from '../catalog/sql/maintenance-changes.js';
export type {
  CatalogChangeEvent,
  CatalogChangeEventPage,
  CatalogChangeEventPageOptions,
  CatalogChangeEventStore,
  CatalogChangeEventType,
  CatalogChangeEventPrincipal,
  CatalogChangeEventRequest,
} from '../catalog/sql/catalog-change-events.js';
export { defaultCatalogChangeEventPageSize }
  from '../catalog/sql/catalog-change-events.js';
export { runWithCatalogChangeEventContext }
  from '../catalog/sql/catalog-change-event-context.js';
export type { CatalogChangeEventContext }
  from '../catalog/sql/catalog-change-event-context.js';
export {
  defaultMaintenanceIntervalMs,
  defaultMaintenancePolicyPageSize,
  defaultOrphanFileAgeMs,
  defaultSnapshotExpirationAgeMs,
  minimumMaintenanceIntervalMs,
  minimumSafeMaintenanceAgeMs,
} from '../catalog/sql/maintenance-policies.js';
export type {
  TableDropOptions,
  TablePurgeOptions,
} from '../catalog/sql/purge.js';
export type {
  CreateIcebergCatalogProject,
  CreateIcebergCatalogWarehouse,
  IcebergCatalogProject,
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
  IcebergCatalogWarehouseStatus,
} from '../catalog/sql/registry.js';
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
