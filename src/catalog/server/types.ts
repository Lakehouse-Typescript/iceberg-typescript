import type { IcebergErrorCode } from '../../errors.js';
import type {
  DeepReadonly,
  FormatVersion,
  Schema,
  TableMetadata,
} from '../../metadata/types.js';
import type { LocalTable } from '../../table/local-table.js';
import type {
  Namespace,
  NamespacePropertyResult,
  TableIdentifier,
  TableMetadataCommitResult,
} from '../types.js';
import type { StorageCredential } from '../rest/types.js';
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
import type { LocalFunctionResponse } from '../sql/function.js';
import type { ViewDefinition } from '../view.js';

type Awaitable<Value> = Value | Promise<Value>;

export interface IcebergRestServerCatalog {
  readonly warehouse: string;
  listNamespaces(
    parent?: Namespace,
    options?: { signal?: AbortSignal },
  ): Awaitable<string[][]>;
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
    options?: MetastoreCreateTableOptions,
  ): Awaitable<TableMetadata>;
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
  registerTable(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
  ): Promise<LocalTable>;
  listViews(namespace: Namespace): Awaitable<TableIdentifier[]>;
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
  loadFunction(identifier: TableIdentifier): Awaitable<LocalFunctionResponse>;
}

export interface IcebergRestAuthorizationContext {
  request: Request;
  action: string;
  namespace?: Namespace;
  identifier?: TableIdentifier;
}

export interface IcebergRestStorageSignContext {
  request: Request;
  identifier: TableIdentifier;
  metadata: DeepReadonly<TableMetadata>;
  tableLocation: string;
  signingRequest: RestStorageSignRequest;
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
  /** Maximum size of a JSON request body. Defaults to 16 MiB. */
  maxRequestBytes?: number;
  /** Authenticate and authorize each request before it reaches the catalog. */
  authorize?: (
    context: IcebergRestAuthorizationContext,
  ) => void | false | Promise<void | false>;
  /** Return short-lived storage credentials for a table. */
  loadStorageCredentials?: (context: {
    request: Request;
    identifier: TableIdentifier;
    metadata: DeepReadonly<TableMetadata>;
    planId?: string;
  }) => Promise<readonly StorageCredential[]>;
  /**
   * Sign a storage request after the table authorization callback allows it.
   */
  signStorageRequest?: (
    context: IcebergRestStorageSignContext,
  ) => Promise<RestStorageSignResult>;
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
  advertised: string[];
  idempotency?: {
    store: IcebergRestIdempotencyStore;
    keyLifetime: string;
    scope: string;
    lifetimeMs: number;
  };
}

export type RestAction = string;
export type RestActionState = {
  value: RestAction;
  idempotency?: { key: string; fingerprint: string };
};

export type { IcebergErrorCode };
