import type { IcebergErrorCode } from '../errors.js';
import type {
  DeepReadonly,
  FormatVersion,
  Schema,
  TableMetadata,
} from '../../metadata/types.js';
import type { LocalTable } from '../../table/local-table.js';
import type {
  CatalogTabularType,
  DeletedCatalogTabular,
  DeletedCatalogTabularPage,
  DeletedCatalogTabularPurgeResult,
  Namespace,
  NamespacePropertyResult,
  TableIdentifier,
  TableMetadataCommitResult,
} from '../types.js';
import type { RestLabels, StorageCredential } from '../rest/types.js';
import type {
  RestStorageSignRequest,
  RestStorageSignResult,
} from '../rest/signing.js';
import type {
  MetastoreCreateTableOptions,
  MetastoreTableMetadataChange,
  MetastoreViewMetadataChange,
  MetastoreViewResponse,
} from '../sql/types.js';
import type { LocalFunctionResponse } from '../sql/catalog/function.js';
import type { ViewDefinition } from '../view.js';
import type { RestMetricsReport } from '../rest/metrics.js';
import type { CatalogTaskQueue } from '../sql/tasks/index.js';
import type { CatalogMaintenancePolicyStore }
  from '../sql/maintenance/policies.js';
import type { CatalogChangeEventStore }
  from '../sql/events/events.js';

type Awaitable<Value> = Value | Promise<Value>;

export interface IcebergRestPageRequest {
  pageToken: string;
  pageSize: number;
  signal?: AbortSignal;
}

export interface IcebergRestPage<Value> {
  values: readonly Value[];
  nextPageToken: string | null;
}

export interface IcebergRestServerCatalog extends
  Partial<
    CatalogTaskQueue & CatalogMaintenancePolicyStore &
      CatalogChangeEventStore
  > {
  readonly warehouse: string;
  listNamespaces(
    parent?: Namespace,
    options?: { signal?: AbortSignal },
  ): Awaitable<string[][]>;
  listNamespacesPage?(
    parent: Namespace,
    options: IcebergRestPageRequest,
  ): Awaitable<IcebergRestPage<Namespace>>;
  createNamespace(
    namespace: Namespace,
    properties?: Readonly<Record<string, string>>,
    options?: { signal?: AbortSignal },
  ): Awaitable<void>;
  loadNamespace(namespace: Namespace): Awaitable<Record<string, string>>;
  updateNamespaceProperties(
    namespace: Namespace,
    change: {
      updates?: Readonly<Record<string, string>>;
      removals?: readonly string[];
    },
  ): Awaitable<NamespacePropertyResult>;
  dropNamespace(namespace: Namespace): Awaitable<boolean>;
  listTables(
    namespace: Namespace,
    options?: { signal?: AbortSignal },
  ): Awaitable<TableIdentifier[]>;
  listTablesPage?(
    namespace: Namespace,
    options: IcebergRestPageRequest,
  ): Awaitable<IcebergRestPage<TableIdentifier>>;
  tableOrViewExists(identifier: TableIdentifier): Awaitable<boolean>;
  loadTable(
    identifier: TableIdentifier,
    options?: { signal?: AbortSignal },
  ): Promise<LocalTable>;
  createTable(
    identifier: TableIdentifier,
    schema: Schema,
    options?: MetastoreCreateTableOptions & { signal?: AbortSignal },
  ): Promise<LocalTable>;
  prepareTableMetadata(
    identifier: TableIdentifier,
    schema: Schema,
    options?: MetastoreCreateTableOptions & { stageCreate?: boolean },
  ): Awaitable<TableMetadata>;
  reserveTableLocation?(
    identifier: TableIdentifier,
    metadata: TableMetadata,
  ): Awaitable<void>;
  releaseTableLocationReservation?(
    identifier: TableIdentifier,
    location: string,
  ): Awaitable<void>;
  loadStagedTableMetadata?(
    identifier: TableIdentifier,
  ): Awaitable<TableMetadata | undefined>;
  commitTableMetadata(
    identifier: TableIdentifier,
    expectedMetadataLocation: string,
    metadata: TableMetadata,
    options?: { signal?: AbortSignal },
  ): Promise<TableMetadataCommitResult>;
  commitTableMetadataTransaction(
    changes: readonly MetastoreTableMetadataChange[],
    options?: { signal?: AbortSignal },
  ): Promise<void>;
  renameTable(from: TableIdentifier, to: TableIdentifier): Awaitable<void>;
  dropTable(identifier: TableIdentifier, options?: boolean): Awaitable<boolean>;
  unregisterTable(
    identifier: TableIdentifier,
  ): Awaitable<TableMetadataCommitResult>;
  registerTable(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
  ): Promise<LocalTable>;
  listViews(namespace: Namespace): Awaitable<TableIdentifier[]>;
  listViewsAcrossCatalog?(options?: {
    signal?: AbortSignal;
  }): Awaitable<TableIdentifier[]>;
  listViewsPage?(
    namespace: Namespace,
    options: IcebergRestPageRequest,
  ): Awaitable<IcebergRestPage<TableIdentifier>>;
  loadView(identifier: TableIdentifier): Awaitable<MetastoreViewResponse>;
  createView(
    identifier: TableIdentifier,
    definition: ViewDefinition,
  ): Awaitable<MetastoreViewResponse>;
  registerView(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
  ): Awaitable<MetastoreViewResponse>;
  commitViewMetadata(
    change: MetastoreViewMetadataChange,
  ): Awaitable<MetastoreViewResponse>;
  renameView(from: TableIdentifier, to: TableIdentifier): Awaitable<void>;
  dropView(identifier: TableIdentifier): Awaitable<boolean>;
  listFunctions(namespace: Namespace): Awaitable<TableIdentifier[]>;
  listFunctionsPage?(
    namespace: Namespace,
    options: IcebergRestPageRequest,
  ): Awaitable<IcebergRestPage<TableIdentifier>>;
  loadFunction(identifier: TableIdentifier): Awaitable<LocalFunctionResponse>;
  softDeleteTabular?(
    identifier: TableIdentifier,
    type: CatalogTabularType,
    expiresAt: number,
    deletedAt?: number,
    location?: string,
  ): Awaitable<DeletedCatalogTabular | undefined>;
  listDeletedTabularsPage?(options: {
    catalogName: string;
    pageToken: string;
    pageSize: number;
  }): Awaitable<DeletedCatalogTabularPage>;
  restoreDeletedTabular?(
    deletedId: string,
    now?: number,
  ): Awaitable<boolean>;
  purgeExpiredDeletedTabulars?(
    limit?: number,
    now?: number,
  ): Promise<DeletedCatalogTabularPurgeResult>;
}

export interface IcebergRestAuthorizationContext {
  request: Request;
  action: string;
  /** Verified caller identity resolved before the request body is read. */
  principal?: IcebergRestAuthorizationPrincipal;
  namespace?: Namespace;
  identifier?: TableIdentifier;
}

export interface IcebergRestAuthorizationPrincipal {
  id: string;
  roles?: readonly string[];
}

export type IcebergRestPrincipalResolver = (
  request: Request,
) => Awaitable<IcebergRestAuthorizationPrincipal | undefined>;

export type IcebergRestAuthorizer = (
  context: IcebergRestAuthorizationContext,
) => boolean | Promise<boolean>;

export type IcebergRestPrincipalAwareAuthorizer =
  IcebergRestAuthorizer & {
    resolvePrincipal?: IcebergRestPrincipalResolver;
    renameResourceGrants?: (
      from: IcebergRestGrantResource,
      to: IcebergRestGrantResource,
    ) => Promise<void>;
    removeResourceGrants?: (
      resource: IcebergRestGrantResource,
    ) => Promise<void>;
  };

export type IcebergRestStorageAccess = 'read-only' | 'read-write';

export interface IcebergRestStorageCredentialContext {
  request: Request;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  /** Maximum storage access granted for this table and request. */
  access: IcebergRestStorageAccess;
  planId?: string;
}

export interface IcebergRestOAuthTokenContext {
  request: Request;
  grantType: 'client_credentials';
  clientId: string;
  clientSecret: string;
  scope?: string;
}

export interface IcebergRestOAuthTokenGrant {
  accessToken: string;
  expiresIn: number;
  scope?: string;
}

export interface IcebergRestOAuthTokenFailure {
  error: 'invalid_client' | 'unauthorized_client' | 'invalid_scope';
  errorDescription?: string;
}

export type IcebergRestGrantSubject =
  | { type: 'principal'; id: string }
  | { type: 'role'; id: string }
  | { type: 'catalog-role'; id: string };

export type IcebergRestGrantResource =
  | { type: 'catalog' }
  | { type: 'namespace'; namespace: Namespace }
  | {
    type: 'table' | 'view' | 'function';
    identifier: TableIdentifier;
  };

export interface IcebergRestGrant {
  catalogId: string;
  subject: IcebergRestGrantSubject;
  resource: IcebergRestGrantResource;
  action: string;
}

export interface IcebergRestAuthorizationGrantChanges {
  catalogId: string;
  writes: readonly IcebergRestGrant[];
  deletes: readonly IcebergRestGrant[];
}

export interface IcebergRestAuthorizationGrantPageQuery {
  catalogId: string;
  resource: IcebergRestGrantResource;
  pageToken: string;
  pageSize: number;
}

export interface IcebergRestAuthorizationGrantPage {
  grants: readonly IcebergRestGrant[];
  nextPageToken: string | null;
}

export interface IcebergRestAuthorizationAuditEvent {
  id: string;
  occurredAt: number;
  catalogId: string;
  projectId?: string;
  warehouseId?: string;
  principal: IcebergRestAuthorizationPrincipal;
  action: string;
  resources: readonly IcebergRestGrantResource[];
  outcome: 'allowed' | 'denied' | 'error';
}

export interface IcebergRestAuthorizationAuditQuery {
  catalogId: string;
  pageToken: string;
  pageSize: number;
  principalId?: string;
  action?: string;
  outcome?: IcebergRestAuthorizationAuditEvent['outcome'];
}

export interface IcebergRestAuthorizationAuditPage {
  events: readonly IcebergRestAuthorizationAuditEvent[];
  nextPageToken: string | null;
}

export interface IcebergRestAuthorizationAuditStore {
  record(event: IcebergRestAuthorizationAuditEvent): Promise<void>;
  list(
    query: IcebergRestAuthorizationAuditQuery,
  ): Promise<IcebergRestAuthorizationAuditPage>;
}

export interface IcebergRestAuthorizationCheck {
  catalogId: string;
  principal: IcebergRestAuthorizationPrincipal;
  catalogRoleIds?: readonly string[];
  resources: readonly IcebergRestGrantResource[];
  action: string;
}

export interface IcebergRestAuthorizationStore {
  grant(grant: IcebergRestGrant): Promise<void>;
  revoke(grant: IcebergRestGrant): Promise<boolean>;
  list(catalogId: string): Promise<IcebergRestGrant[]>;
  isAllowed(check: IcebergRestAuthorizationCheck): Promise<boolean>;
  renameResourceGrants?(
    catalogId: string,
    from: IcebergRestGrantResource,
    to: IcebergRestGrantResource,
  ): Promise<void>;
  removeResourceGrants?(
    catalogId: string,
    resource: IcebergRestGrantResource,
  ): Promise<void>;
  isAllowedWithCatalogRoles?(
    check: IcebergRestAuthorizationCheck,
    identityRoleIds: readonly string[],
  ): Promise<boolean>;
}

export interface IcebergRestGrantManagementStore
  extends IcebergRestAuthorizationStore
{
  apply(changes: IcebergRestAuthorizationGrantChanges): Promise<void>;
  listResource(
    query: IcebergRestAuthorizationGrantPageQuery,
  ): Promise<IcebergRestAuthorizationGrantPage>;
}

export interface IcebergRestCatalogRole {
  catalogId: string;
  id: string;
  properties: Readonly<Record<string, string>>;
  createdAt: number;
  lastUpdatedAt: number;
  entityVersion: number;
}

export interface IcebergRestCatalogRoleStore {
  createCatalogRole(input: {
    catalogId: string;
    id: string;
    properties?: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole>;
  listCatalogRoles(catalogId: string): Promise<IcebergRestCatalogRole[]>;
  getCatalogRole(
    catalogId: string,
    roleId: string,
  ): Promise<IcebergRestCatalogRole | undefined>;
  updateCatalogRole(input: {
    catalogId: string;
    id: string;
    currentVersion: number;
    properties: Readonly<Record<string, string>>;
  }): Promise<IcebergRestCatalogRole>;
  deleteCatalogRole(catalogId: string, roleId: string): Promise<boolean>;
  bindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<void>;
  unbindIdentityRole(
    catalogId: string,
    roleId: string,
    identityRoleId: string,
  ): Promise<boolean>;
  listIdentityRoles(catalogId: string, roleId: string): Promise<string[]>;
  resolveCatalogRoleIds(
    catalogId: string,
    identityRoleIds: readonly string[],
  ): Promise<string[]>;
}

export interface IcebergRestStorageSignContext {
  request: Request;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  tableLocation: string;
  signingRequest: RestStorageSignRequest;
}

export interface IcebergRestMetricsContext {
  request: Request;
  identifier: TableIdentifier;
  report: RestMetricsReport;
}

export interface IcebergRestTableResponseContext {
  request: Request;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  metadataLocation?: string | URL;
}

export interface IcebergRestTableEnrichment {
  config?: Readonly<Record<string, string>>;
  readRestrictions?: unknown;
  labels?: RestLabels;
}

export interface IcebergRestIdempotencyStore {
  /**
   * Atomically run or replay a keyed mutation. Implementations should reject
   * a key reused with a different fingerprint using
   * `IcebergError('IDEMPOTENCY_KEY_REUSED', ...)`, replay finalized 2xx and
   * deterministic 4xx responses, and leave transient errors and 5xx responses
   * retryable.
   */
  run(
    request: {
      key: string;
      scope: string;
      fingerprint: string;
      lifetimeMs: number;
    },
    execute: () => Promise<Response>,
  ): Promise<Response>;
}

/**
 * Persists completed REST scan plans and indexes their opaque task tokens.
 * The value passed to `put` is Iceberg JSON, so exact 64-bit integers survive
 * durable storage. Implementations should atomically store the plan and token
 * index, expire both at `expiresAt`, and make repeated reads safe.
 */
export interface IcebergRestScanPlanStore {
  put(
    planId: string,
    value: string,
    taskIds: readonly string[],
    expiresAt: number,
  ): Promise<void>;
  get(planId: string): Promise<string | undefined>;
  getTask(taskId: string): Promise<{
    planId: string;
    value: string;
  } | undefined>;
  delete(planId: string): Promise<void>;
}

export interface IcebergRestServerOptions {
  /** URL path where this handler is mounted. Defaults to `/v1`. */
  basePath?: string;
  /** Iceberg REST catalog prefix, represented as slash-separated path parts. */
  prefix?: string;
  /** A single character used to separate namespace components in REST paths. */
  namespaceSeparator?: string;
  /** Safe catalog defaults returned from `/config`. */
  properties?: Readonly<Record<string, string>>;
  /** Default format version for new tables. */
  defaultFormatVersion?: FormatVersion;
  /** Default page size for namespace and table listings. */
  pageSize?: number;
  /** Enable recoverable table and view deletion for this warehouse. */
  softDelete?: { retentionMs: number };
  /** Maximum size of a JSON request body. Defaults to 16 MiB. */
  maxRequestBytes?: number;
  /** Return true only after the request passes its authorization check. */
  authorize?: IcebergRestPrincipalAwareAuthorizer;
  /** Validate credentials and return a stable caller ID before body reads. */
  resolvePrincipal?: IcebergRestPrincipalResolver;
  /** Allow requests without an authorization callback. Defaults to false. */
  allowUnauthenticated?: boolean;
  /** Filter denied listings through per-resource read authorization. */
  filterUnauthorizedListings?: boolean;
  /** Return short-lived storage credentials for a table. */
  loadStorageCredentials?: (
    context: IcebergRestStorageCredentialContext,
  ) => Promise<readonly StorageCredential[]>;
  /** Exchange client credentials for an access token. */
  issueOAuthToken?: (
    context: IcebergRestOAuthTokenContext,
  ) => Awaitable<
    IcebergRestOAuthTokenGrant | IcebergRestOAuthTokenFailure | undefined
  >;
  /**
   * Sign a storage request after the table authorization callback allows it.
   */
  signStorageRequest?: (
    context: IcebergRestStorageSignContext,
  ) => Promise<RestStorageSignResult>;
  /** Process a validated scan or commit metrics report from a REST client. */
  reportMetrics?: (
    context: IcebergRestMetricsContext,
  ) => void | Promise<void>;
  /** Execute one SQL statement for the optional `POST /sql` endpoint. */
  executeSql?: (
    context: IcebergRestSqlExecutionContext,
  ) => unknown | Promise<unknown>;
  /**
   * Mark the SQL executor as applying every read restriction for each table
   * it reads. SQL is denied when table enrichment is configured without this.
   */
  executeSqlEnforcesReadRestrictions?: boolean;
  /** Add request-aware configuration, restrictions, and labels to responses. */
  loadTableEnrichment?: (
    context: IcebergRestTableResponseContext,
  ) => IcebergRestTableEnrichment | Promise<IcebergRestTableEnrichment>;
  /** Enable REST mutation retries with a store that supports atomic replay. */
  idempotency?: {
    store: IcebergRestIdempotencyStore;
    /** ISO-8601 duration advertised as `idempotency-key-lifetime`.
     * Defaults to `PT30M`.
     */
    keyLifetime?: string;
    /** Stable identifier when one store is shared across catalogs. */
    scope?: string;
  };
  /** Store for REST scan plans that are returned in deferred task batches. */
  scanPlanStore?: IcebergRestScanPlanStore;
  /** Number of file tasks returned in each REST scan planning response. */
  scanPlanBatchSize?: number;
  /** Lifetime for deferred REST scan plans. Defaults to 30 minutes. */
  scanPlanLifetimeMs?: number;
}

export interface IcebergRestSqlExecutionContext {
  sql: string;
  parameters?: readonly unknown[];
  request: Request;
  signal: AbortSignal;
  principal?: IcebergRestAuthorizationPrincipal;
  loadReadRestrictions: (
    context: IcebergRestSqlReadRestrictionContext,
  ) => Promise<unknown>;
}

export interface IcebergRestSqlReadRestrictionContext {
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  metadataLocation?: string | URL;
}

export interface RestServerContext {
  catalog: IcebergRestServerCatalog;
  options: IcebergRestServerOptions;
  basePath: string;
  prefixSegments: string[];
  separator: string;
  pageSize: number;
  maxRequestBytes: number;
  defaults: Record<string, string>;
  overrides: Record<string, string>;
  advertised: string[];
  idempotency?: {
    store: IcebergRestIdempotencyStore;
    keyLifetime: string;
    scope: string;
    lifetimeMs: number;
  };
  scanPlanBatchSize: number;
  scanPlanLifetimeMs: number;
}

export type RestAction = string;
export type RestActionState = {
  value: RestAction;
  principal?: IcebergRestAuthorizationPrincipal;
  idempotency?: { key: string; fingerprint: string; scope?: string };
};

export type { IcebergErrorCode };
