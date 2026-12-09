import type { ChangelogScanOptions } from '../../scan/changes/changelog.js';
import type { TableIdentifier } from '../types.js';
import type { Constraint } from '../../metadata/schema/constraints.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type {
  SnapshotExpirationOptions,
} from '../../maintenance/expiration/index.js';
import type {
  SnapshotCleanupLevel,
} from '../../maintenance/expiration/files.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { FunctionMetadata } from '../../function-metadata/index.js';
import type {
  TableDefinitionOptions,
} from '../../metadata/initial-metadata.js';
import type { Schema, TableMetadata } from '../../metadata/index.js';
import type { RestAzureOptions } from './providers/azure.js';
import type { RestGcsOptions } from './providers/gcs.js';
import type { RestOAuth2Options } from './oauth2-session.js';
import type { S3FileIOOptions } from '../../io/s3/types.js';
import type {
  RestRemoteSigningConfig,
  RestStorageSignRequest,
  RestStorageSignResult,
} from './signing.js';

export type FunctionIdentifier = TableIdentifier;

export interface RestFunctionResponse {
  metadata: FunctionMetadata;
  metadataLocation?: string;
}
export type {
  NamespacePropertyUpdate as RestNamespacePropertyUpdate,
  NamespacePropertyResult as RestNamespacePropertyResult,
} from '../types.js';
export interface RestLoadOptions {
  referencedBy?: readonly TableIdentifier[];
  signal?: AbortSignal | undefined;
}
export interface RestChangelogScanOptions
  extends ChangelogScanOptions, RestLoadOptions {
  planning?: 'client';
}
export type SnapshotLoadMode = 'all' | 'refs';

export interface RestTableLoadOptions extends RestLoadOptions {
  snapshots?: SnapshotLoadMode;
  /**
   * Reject returned metadata for a different table UUID. On a 304, the caller
   * retains its cached metadata.
   */
  expectedUuid?: string | undefined;
}
export type RestTableWriteOptions<Options> =
  Options & Pick<RestTableLoadOptions, 'expectedUuid'>;

export interface RestSnapshotExpirationOptions
  extends SnapshotExpirationOptions, RestLoadOptions {
  /** File cleanup level; defaults to `all` for REST tables. */
  cleanupLevel?: SnapshotCleanupLevel | undefined;
  /**
   * Prune schema and partition spec definitions not referenced by retained
   * snapshots.
   */
  cleanExpiredMetadata?: boolean | undefined;
  encryption?: EncryptionOptions;
}
export interface RestLocationUpdateOptions
  extends Pick<RestLoadOptions, 'signal'> {
  /**
   * The destination already contains each artifact at its original
   * table-relative path.
   */
  relativePaths?: 'rebase';
}
export interface RestLoadCredentialsOptions
  extends RestLoadOptions, RestTableCommitOptions {
  planId?: string;
}
export interface StorageCredential {
  prefix: string;
  config: Record<string, string>;
}
export interface RestFileIOContext {
  loadCredentials(): Promise<StorageCredential[]>;
  signStorageRequest(
    request: RestStorageSignRequest,
  ): Promise<RestStorageSignResult>;
}
export interface RestSignerOptions {
  origin: string | URL;
  token?: string | (() => string | Promise<string>);
  headers?: NonNullable<RequestInit['headers']>;
}
export type RestMetadataLocationGuard = (
  expectedMetadataLocation: string,
  identifier: Readonly<TableIdentifier>,
) => { type: string } & Record<string, unknown>;
export type RestConstraintUpdateAdapter = (
  change: Readonly<{
    identifier: TableIdentifier;
    previous: readonly Constraint[];
    constraints: readonly Constraint[];
    lastConstraintId: number;
  }>,
) => readonly ({ action: string } & Record<string, unknown>)[];
/** Resolve v4 table locations from catalog-specific response configuration.
 * A top-level `table-location` and `config["table-location"]` take precedence.
 */
export type RestTableLocationResolver = (
  identifier: Readonly<TableIdentifier>,
  context: {
    readonly metadataLocation: string | undefined;
    readonly config: Readonly<Record<string, string>>;
  },
) => string | URL | undefined;

interface CatalogTransportSettings {
  warehouse?: string;
  properties?: Record<string, string>;
  headers?: NonNullable<RequestInit['headers']>;
  fetch?: typeof fetch;
  /** Limits dispatch, stalls in successful reads, and time for mutations. */
  timeoutMs?: number;
}

type DelegatedStorageAccess = 'vended-credentials' | 'remote-signing';

export type RestAccessDelegation =
  | DelegatedStorageAccess
  | 'none'
  | false
  | readonly DelegatedStorageAccess[];

export interface RestS3Options extends Omit<
  S3FileIOOptions,
  'signal' | 'signStorageRequest' | 'deleteBatchSize'
> {
  remoteSigning?: boolean;
  conditionalDelete?: boolean;
}

interface CatalogStorageSettings {
  /** Access mechanisms to request, or false to omit the delegation header. */
  accessDelegation?: RestAccessDelegation;
  remoteSigner?: RestSignerOptions;
  s3?: RestS3Options;
  gcs?: RestGcsOptions;
  azure?: RestAzureOptions;
  /** Opt in to built-in filesystem access for a trusted REST catalog. */
  allowLocalFileIO?: boolean;
  fileIO?: (
    table: RestTableResponse,
    context: RestFileIOContext,
  ) => FileIO | Promise<FileIO>;
}

interface CatalogExtensions {
  /**
   * The connected catalog's atomic requirement for its current metadata file
   * location.
   */
  metadataLocationGuard?: RestMetadataLocationGuard;
  /**
   * Encodes constraint changes with the connected catalog's extension actions.
   */
  constraintUpdates?: RestConstraintUpdateAdapter;
  /**
   * Supplies the base location of v4 tables whose catalog stores it outside
   * metadata.
   */
  resolveTableLocation?: RestTableLocationResolver;
}
interface RestCatalogSettings extends
  CatalogTransportSettings, CatalogStorageSettings, CatalogExtensions {}

export type RestCatalogOptions = RestCatalogSettings &
  (
    | { token?: RestSignerOptions['token']; oauth2?: never }
    | { token?: never; oauth2: RestOAuth2Options }
  );
export interface RestFieldLabels {
  'field-id': number;
  labels: Record<string, string>;
}
export interface RestLabels {
  'object-labels'?: Record<string, string>;
  fields?: RestFieldLabels[];
}
export interface RestTableResponse {
  metadata: TableMetadata;
  metadataLocation?: string;
  config: Record<string, string>;
  storageCredentials: StorageCredential[];
  remoteSigningConfig?: RestRemoteSigningConfig;
  readRestrictions?: unknown;
  labels?: RestLabels;
  etag?: string;
}
export interface RestUnregisterTableResult {
  metadata: TableMetadata;
  metadataLocation: string;
}
export interface RestRegisterTableOptions {
  signal?: AbortSignal | undefined;
  overwrite?: boolean;
}
interface RestTableDefinition extends TableDefinitionOptions {
  location?: string | undefined;
}
export interface RestCreateTable extends RestTableDefinition {
  schema: Schema;
  stageCreate?: boolean;
}
export interface RestCreateTableOptions extends RestTableDefinition {
  signal?: AbortSignal | undefined;
}

export type {
  CommitRequirement, TableCommit, TableUpdate,
} from './commit-types.js';

export interface RestTableCommitOptions
  extends Pick<RestLoadOptions, 'signal'> {
  token?: string | undefined;
  /** Resource configuration returned when the table or view was loaded. */
  authConfig?: Readonly<Record<string, string>> | undefined;
}

