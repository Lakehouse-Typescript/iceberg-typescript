/** @module iceberg-typescript/maintenance */

import type {
  CompactOptions,
  CompactionPlan,
  CompactionPlanOptions,
} from '../maintenance/compact.js';
import type { LocalSnapshotExpirationOptions }
  from '../maintenance/expiration.js';
import type { IcebergTable } from '../table/iceberg-table.js';
import type {
  OrphanFileCleanupOptions,
  OrphanFileCleanupResult,
} from '../maintenance/orphan-files.js';
import type { LocalTable } from '../table/local-table.js';

export {
  runCatalogTaskWorker,
  runDeletedTabularPurgeWorker,
} from '../maintenance/task-worker.js';
export {
  catalogMaintenanceReconcileTaskType,
  catalogMaintenanceTaskType,
  defaultMaintenanceFullReconcileIntervalMs,
  defaultMaintenanceScheduleCheckIntervalMs,
  reconcileCatalogMaintenance,
  runCatalogMaintenanceWorker,
} from '../maintenance/catalog-maintenance-worker.js';
export type {
  CatalogTaskProcessor,
  CatalogTaskWorkerOptions,
  DeletedTabularPurgeWorkerCatalog,
} from '../maintenance/task-worker.js';
export type {
  CatalogMaintenanceWorkerCatalog,
  CatalogMaintenanceWorkerOptions,
  MaintenancePage,
  MaintenancePageRequest,
} from '../maintenance/catalog-maintenance-worker.js';
export type {
  CatalogMaintenanceChange,
  CatalogMaintenanceChangePage,
  CatalogMaintenanceChangePageOptions,
  CatalogMaintenanceChangeStore,
} from '../catalog/sql/maintenance-changes.js';

export type { LocalTable as LocalTableInstance }
  from '../table/local-table.js';

export { planSnapshotExpiration } from '../maintenance/expiration-plan.js';
export { retainedSnapshotFiles } from '../maintenance/expiration-files.js';
export type {
  RefRetentionOptions,
  SnapshotExpirationOptions,
  SnapshotExpirationPlan,
} from '../maintenance/expiration-plan.js';
export type {
  CompactOptions,
  CompactionBatch,
  CompactionPlan,
  CompactionPlanOptions,
} from '../maintenance/compact.js';
export type { LocalSnapshotExpirationOptions }
  from '../maintenance/expiration.js';
export type { SnapshotCleanupLevel } from '../maintenance/expiration-files.js';
export type {
  OrphanFileCleanupOptions,
  OrphanFileCleanupResult,
} from '../maintenance/orphan-files.js';

export function planCompaction(
  table: Pick<IcebergTable, 'planCompaction'>,
  options?: CompactionPlanOptions,
): Promise<CompactionPlan> {
  return table.planCompaction(options);
}

export function compact(
  table: Pick<LocalTable, 'compact'>,
  options?: CompactOptions,
): Promise<LocalTable> {
  return table.compact(options);
}

export function expireSnapshots(
  table: Pick<LocalTable, 'expireSnapshots'>,
  options?: LocalSnapshotExpirationOptions,
): Promise<LocalTable> {
  return table.expireSnapshots(options);
}

export function removeOrphanFiles(
  table: Pick<LocalTable, 'removeOrphanFiles'>,
  options?: OrphanFileCleanupOptions,
): Promise<OrphanFileCleanupResult> {
  return table.removeOrphanFiles(options);
}

export {
  LocalSnapshotCleanupError,
  OrphanFileCleanupError,
  PartialCompactionError,
} from '../commit/errors.js';
export type {
  CompactionClustering,
  CompactionSelection,
  PartialCompactionOptions,
} from '../maintenance/compact.js';
export type {
  FileRewriteSelection,
  RewriteJobOrder,
} from '../maintenance/rewrite-file-groups.js';
export type {
  RewritePositionDeleteFilesOptions,
} from '../maintenance/rewrite-position-deletes.js';
export type { ConvertEqualityDeletesOptions }
  from '../maintenance/convert-equality-deletes.js';
export type {
  FileMetricsRepair,
  FileMetricsRepairReport,
  FileMetricsRepairResult,
  RepairFileMetricsOptions,
} from '../maintenance/repair-file-metrics.js';
export type { RewriteManifestsOptions }
  from '../maintenance/rewrite-manifests.js';
export type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
} from '../catalog/sql/retention.js';
