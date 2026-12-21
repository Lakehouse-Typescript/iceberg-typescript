/** @module iceberg-typescript/rest */

export {
  RestCatalog,
  RestCatalogError,
  RestCommitUnknownError,
} from '../catalog/rest/catalog.js';
export type { RestCatalogConnectOptions }
  from '../catalog/rest/catalog.js';
export { applyTableCommit, validateTableCommitRequirements }
  from '../catalog/rest/apply-commit.js';
export { applyTableCreateCommit }
  from '../catalog/rest/apply-create-commit.js';
export { RestOAuth2Error } from '../catalog/rest/oauth2-session.js';
export { TableScan } from '../scan/builder.js';
export { catalogErrorResponseDetails } from '../catalog/errors.js';
export type { RestOAuth2Options } from '../catalog/rest/oauth2-session.js';
export type {
  CatalogListOptions,
  CatalogOperationOptions,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
}
  from '../catalog/types.js';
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
  RestMultiTableTransaction,
  RestTransaction,
} from '../catalog/rest/transaction/index.js';
export type {
  RestBatchScanOptions,
  RestCountRowsOptions,
  RestFileScanTask,
  RestIncrementalAppendOptions,
  RestScanFile,
  RestScanOptions,
  RestScanPlan,
} from '../catalog/rest/scan/index.js';
export type {
  RestViewCommitOptions,
  RestViewDefinition,
  RestViewResponse,
  ViewCommit,
  ViewRequirement,
  ViewUpdate,
} from '../catalog/rest/view.js';
export type {
  CommitRequirement,
  FunctionIdentifier,
  RestAccessDelegation,
  RestCatalogOptions,
  RestChangelogScanOptions,
  RestConstraintUpdateAdapter,
  RestCreateTable,
  RestCreateTableOptions,
  RestFileIOContext,
  RestFieldLabels,
  RestFunctionResponse,
  RestLabels,
  RestLoadCredentialsOptions,
  RestLoadOptions,
  RestLocationUpdateOptions,
  RestMetadataLocationGuard,
  RestNamespacePropertyResult,
  RestNamespacePropertyUpdate,
  RestRegisterTableOptions,
  RestSignerOptions,
  RestSnapshotExpirationOptions,
  RestTableCommitOptions,
  RestTableLoadOptions,
  RestTableLocationResolver,
  RestTableResponse,
  RestUnregisterTableResult,
  StorageCredential,
  TableCommit,
  TableUpdate,
} from '../catalog/rest/types.js';

export type { RestTable } from '../catalog/rest/table.js';

export type {
  RestCommitReport,
  RestCounterResult,
  RestMetricResult,
  RestMetricsReport,
  RestMetricsReportOptions,
  RestScanReport,
  RestTimerResult,
} from '../catalog/rest/metrics.js';
export type {
  RestRemoteSigningConfig,
  RestStorageSignRequest,
  RestStorageSignResult,
} from '../catalog/rest/signing.js';
export type { RestS3Options } from '../catalog/rest/types.js';
export type { RestGcsOptions } from '../catalog/rest/providers/gcs.js';
export type { RestAzureOptions } from '../catalog/rest/providers/azure.js';
