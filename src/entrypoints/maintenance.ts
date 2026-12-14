/** @module iceberg-typescript/maintenance */

import type {
  CompactOptions,
  CompactionGroupOptions,
  CompactionGroupResult,
  CompactionPlan,
  CompactionPlanOptions,
} from '../maintenance/compaction/index.js';
import type { LocalSnapshotExpirationOptions }
  from '../maintenance/expiration/index.js';
import type { IcebergTable } from '../table/iceberg-table.js';
import type {
  OrphanFileCleanupOptions,
  OrphanFileCleanupResult,
} from '../maintenance/files/orphans.js';
import type { LocalTable } from '../table/local-table.js';
import type { CatalogTaskQueue } from '../catalog/sql/tasks/index.js';
import type {
  CatalogTaskProcessor,
  CatalogTaskWorkerOptions,
  DeletedTabularPurgeWorkerCatalog,
} from '../maintenance/tasks/worker.js';
import type {
  CatalogMaintenanceWorkerCatalog,
  CatalogMaintenanceWorkerOptions,
} from '../maintenance/catalog/worker.js';

export {
  catalogMaintenanceReconcileTaskType,
  catalogMaintenanceTaskType,
  defaultMaintenanceFullReconcileIntervalMs,
  defaultMaintenanceScheduleCheckIntervalMs,
} from '../maintenance/catalog/constants.js';

export type {
  CatalogTaskProcessor,
  CatalogTaskWorkerOptions,
  DeletedTabularPurgeWorkerCatalog,
} from '../maintenance/tasks/worker.js';
export type {
  CatalogMaintenanceWorkerCatalog,
  CatalogMaintenanceWorkerOptions,
  MaintenancePage,
  MaintenancePageRequest,
} from '../maintenance/catalog/worker.js';

export async function runCatalogTaskWorker(
  queue: CatalogTaskQueue,
  processTask: CatalogTaskProcessor,
  options: CatalogTaskWorkerOptions = {},
): Promise<void> {
  return (await import('../maintenance/tasks/worker.js'))
    .runCatalogTaskWorker(queue, processTask, options);
}

export async function runDeletedTabularPurgeWorker(
  catalog: DeletedTabularPurgeWorkerCatalog,
  options: CatalogTaskWorkerOptions = {},
): Promise<void> {
  return (await import('../maintenance/tasks/worker.js'))
    .runDeletedTabularPurgeWorker(catalog, options);
}

export async function reconcileCatalogMaintenance(
  catalog: CatalogMaintenanceWorkerCatalog,
  signal?: AbortSignal,
  now?: number,
): Promise<number> {
  return (await import('../maintenance/catalog/scheduler.js'))
    .reconcileCatalogMaintenance(catalog, signal, now);
}

export async function runCatalogMaintenanceWorker(
  catalog: CatalogMaintenanceWorkerCatalog,
  options: CatalogMaintenanceWorkerOptions = {},
): Promise<void> {
  return (await import('../maintenance/catalog/worker.js'))
    .runCatalogMaintenanceWorker(catalog, options);
}
export type {
  CatalogMaintenanceChange,
  CatalogMaintenanceChangePage,
  CatalogMaintenanceChangePageOptions,
  CatalogMaintenanceChangeStore,
} from '../catalog/sql/maintenance/changes.js';

export type { LocalTable as LocalTableInstance }
  from '../table/local-table.js';

export { planSnapshotExpiration } from '../maintenance/expiration/plan.js';
export { retainedSnapshotFiles } from '../maintenance/expiration/files.js';
export type {
  RefRetentionOptions,
  SnapshotExpirationOptions,
  SnapshotExpirationPlan,
} from '../maintenance/expiration/plan.js';
export type {
  CompactOptions,
  CompactionGroupOptions,
  CompactionGroupResult,
  CompactionBatch,
  CompactionPlan,
  CompactionPlanOptions,
} from '../maintenance/compaction/index.js';
export type { CompactionCommitter }
  from '../maintenance/compaction/distributed.js';
export {
  commitDistributedCompaction,
  compactionResultsToFileDelta,
} from '../maintenance/compaction/distributed.js';
export {
  parseCompactionGroupResult,
  parseCompactionPlan,
  serializeCompactionGroupResult,
  serializeCompactionPlan,
} from '../maintenance/compaction/protocol.js';
export type { LocalSnapshotExpirationOptions }
  from '../maintenance/expiration/index.js';
export type { SnapshotCleanupLevel } from '../maintenance/expiration/files.js';
export type {
  OrphanFileCleanupOptions,
  OrphanFileCleanupResult,
} from '../maintenance/files/orphans.js';

export function planCompaction(
  table: Pick<IcebergTable, 'planCompaction'>,
  options?: CompactionPlanOptions,
): Promise<CompactionPlan> {
  return table.planCompaction(options);
}

export function executeCompactionGroup(
  table: Pick<IcebergTable, 'executeCompactionGroup'>,
  plan: CompactionPlan,
  groupId: number,
  options?: CompactionGroupOptions,
): Promise<CompactionGroupResult> {
  return table.executeCompactionGroup(plan, groupId, options);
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
} from '../maintenance/compaction/index.js';
export type {
  FileRewriteSelection,
  RewriteJobOrder,
} from '../maintenance/files/rewrite-groups.js';
export type {
  RewritePositionDeleteFilesOptions,
} from '../maintenance/deletes/position-rewrite.js';
export type { ConvertEqualityDeletesOptions }
  from '../maintenance/deletes/equality-conversion.js';
export type {
  FileMetricsRepair,
  FileMetricsRepairReport,
  FileMetricsRepairResult,
  RepairFileMetricsOptions,
} from '../maintenance/files/repair-metrics.js';
export type { RewriteManifestsOptions }
  from '../maintenance/manifests/rewrite.js';
export type {
  MetadataCleanupOptions,
  MetadataCleanupResult,
} from '../catalog/sql/maintenance/retention.js';
