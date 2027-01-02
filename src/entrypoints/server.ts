/** @module iceberg-typescript/server */

export {
  createIcebergRestRBACAuthorizer,
  createIcebergRestHandler,
  createIcebergRestTableAccessHandler,
  createIcebergRestManagementHandler,
  createS3StorageRequestSigner,
  createS3StorageCredentialVendor,
  createGcsStorageCredentialVendor,
  createAzureStorageCredentialVendor,
  createIcebergRestCedarAuthorizer,
  createIcebergRestOidcPrincipalResolver,
} from '../catalog/server/rest/transport/handler.js';
export {
  createIcebergRestWarehouseHandler,
  type IcebergRestWarehouseHandlerOptions,
} from '../catalog/server/warehouse-handler.js';
export { decodePathPart } from '../catalog/server/rest/transport/protocol.js';
export { icebergRestEndpointList } from
  '../catalog/server/rest/transport/endpoints.js';
export type { IcebergRestEndpointCapabilities } from
  '../catalog/server/rest/transport/endpoints.js';
export {
  tableResponse,
} from '../catalog/server/rest/transport/response-shapes.js';
export {
  loadTableStorageCredentials,
  matchesIfNoneMatch,
  parseStorageDelegationHeader,
  storageCredentialRefreshEndpoint,
  tableEtag,
  withStorageCredentialRefreshEndpoint,
} from '../catalog/server/rest/table/response.js';
export type {
  StorageDelegationMechanisms,
} from '../catalog/server/rest/table/response.js';
export {
  isStorageLocationWithin,
  normalizeStorageLocation,
  storageLocationIdentity,
  storageLocationLookupKeys,
  storageLocationPrefixEntries,
  storageLocationsOverlap,
} from '../io/locations/storage-location.js';
export type {
  NormalizedStorageLocation,
  StorageLocationPrefix,
} from '../io/locations/storage-location.js';
export type {
  IcebergRestAuthorizer,
  IcebergRestPrincipalAwareAuthorizer,
  IcebergRestPrincipalResolver,
  CatalogTabularType,
  DeletedCatalogTabular,
  DeletedCatalogTabularPage,
  DeletedCatalogTabularPurgeResult,
  IcebergRestAuthorizationGrantChanges,
  IcebergRestAuthorizationGrantPage,
  IcebergRestAuthorizationGrantPageQuery,
  IcebergRestAuthorizationAuditEvent,
  IcebergRestAuthorizationAuditPage,
  IcebergRestAuthorizationAuditQuery,
  IcebergRestAuthorizationAuditStore,
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
  IcebergRestAuthorizationCheck,
  IcebergRestAuthorizationContext,
  IcebergRestAuthorizationPrincipal,
  IcebergRestAuthorizationStore,
  IcebergRestGrant,
  IcebergRestGrantManagementStore,
  IcebergRestGrantResource,
  IcebergRestGrantSubject,
  IcebergRestIdempotencyStore,
  IcebergRestMetricsContext,
  IcebergRestErrorContext,
  IcebergRestOAuthTokenFailure,
  IcebergRestOAuthTokenContext,
  IcebergRestOAuthTokenGrant,
  IcebergRestPage,
  IcebergRestPageRequest,
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  IcebergRestScanPlanStore,
  IcebergRestTableAccessCatalog,
  IcebergRestTableAccessTable,
  IcebergRestStorageSignContext,
  IcebergRestStorageAccess,
  IcebergRestStorageCredentialContext,
  IcebergRestTableEnrichment,
  IcebergRestTableResponseContext,
  IcebergRestRBACOptions,
  IcebergRestManagementAuthorizationContext,
  IcebergRestManagementHandlerOptions,
  S3SignerSetting,
  S3StorageRequestSignerOptions,
  S3StorageCredentialAccess,
  S3StorageCredentialSetting,
  S3StorageCredentialVendor,
  S3StorageCredentialVendorOptions,
  GcsStorageCredentialAccess,
  GcsSourceAuthClient,
  GcsStorageCredentialSetting,
  GcsStorageCredentialVendor,
  GcsStorageCredentialVendorOptions,
  AzureStorageCredentialAccess,
  AzureStorageTokenCredential,
  AzureStorageCredentialSetting,
  AzureStorageCredentialVendor,
  AzureStorageCredentialVendorOptions,
  IcebergRestCedarAttributes,
  IcebergRestCedarAuthorizerOptions,
  IcebergRestCedarSchema,
  IcebergRestOidcPrincipalResolverOptions,
} from '../catalog/server/rest/transport/handler.js';
export type {
  CatalogTask,
  CatalogTaskPage,
  CatalogTaskPageOptions,
  CatalogTaskQueueStats,
  CatalogTaskStatus,
  CatalogTaskTypeStats,
  EnqueueCatalogTask,
} from '../catalog/server/rest/transport/handler.js';
export type {
  CatalogApplicableMaintenancePolicy,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyContent,
  CatalogMaintenancePolicyPage,
  CatalogMaintenancePolicyPageOptions,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyStore,
  CatalogMaintenancePolicyType,
} from '../catalog/server/rest/transport/handler.js';
export type {
  CatalogChangeEvent,
  CatalogChangeEventPage,
  CatalogChangeEventPageOptions,
  CatalogChangeEventStore,
  CatalogChangeEventType,
} from '../catalog/server/rest/transport/handler.js';
export type {
  RestStorageSignRequest,
  RestStorageSignResult,
} from '../catalog/rest/signing.js';
export type {
  MetastoreTableMetadataChange,
  MetastoreTableMetadataCheck,
  MetastoreTableMetadataTransactionEntry,
  MetastoreViewMetadataChange,
} from '../catalog/sql/types.js';
