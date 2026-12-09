export type Namespace = readonly string[];
export interface TableIdentifier {
  namespace: Namespace;
  name: string;
}

export interface CatalogOperationOptions {
  signal?: AbortSignal | undefined;
  /** Remove grants in the same catalog transaction when supported. */
  removeResourceGrants?: boolean | undefined;
  /** Move grants in the same catalog transaction when supported. */
  moveResourceGrants?: boolean | undefined;
}

export interface CatalogRegisterTableOptions extends CatalogOperationOptions {
  overwrite?: boolean | undefined;
}

export interface CatalogUnregisterTableResult {
  metadata: import('../metadata/types.js').TableMetadata;
  metadataLocation: string;
}

export interface TableStoragePlacement {
  readonly location: string;
  readonly 'table-uuid'?: string | undefined;
}

export interface TableRenameOptions extends CatalogOperationOptions {
  expectedMetadataLocation?: string | undefined;
}

export interface TableRegistrationOptions extends CatalogOperationOptions {
  overwrite?: boolean;
  validate?: (
    metadata: import('../metadata/types.js').TableMetadata,
    metadataLocation: string,
  ) => Promise<void>;
  /** Authorize the original identifier during cross-namespace recovery. */
  authorizeRecovery?: (source: TableIdentifier) => Promise<void>;
}

/** Options for a catalog listing. */
export interface CatalogListOptions extends CatalogOperationOptions {
  /** Maximum number of results to return. Zero returns no results. */
  limit?: number | undefined;
  /** Maximum results per page. SQL iterators default to 100. */
  pageSize?: number | undefined;
}

export type CatalogTabularType = 'table' | 'view';

export interface DeletedCatalogTabular {
  id: string;
  type: CatalogTabularType;
  identifier: TableIdentifier;
  /** Retained storage root used by catalog location-safety checks. */
  location?: string;
  /** Retained metadata pointer used by catalog storage-safety checks. */
  metadataLocation?: string;
  deletedAt: number;
  expiresAt: number;
}

export interface DeletedCatalogTabularPage {
  values: readonly DeletedCatalogTabular[];
  nextPageToken: string | null;
}

export interface DeletedCatalogTabularPurgeResult {
  purged: number;
  failed: number;
}

export interface CatalogTableLocation {
  readonly identifier: TableIdentifier;
  readonly metadataLocation: string | undefined;
  readonly location: string | undefined;
  readonly namespaceLocation?: string | undefined;
}

export interface CatalogNamespaceLocation {
  readonly namespace: Namespace;
  readonly location: string | undefined;
}

export type ListTablesOptions = CatalogListOptions;

export interface ListTableLocationsOptions {
  signal?: AbortSignal | undefined;
  overlappingLocation?: string | undefined;
  identifier?: TableIdentifier | undefined;
  includeNamespaceLocation?: boolean | undefined;
  /** Return indexed paths without reading or repairing table metadata. */
  metadataOnly?: boolean | undefined;
}

export interface NamespacePropertyUpdate {
  updates?: Readonly<Record<string, string>>;
  removals?: readonly string[];
}

export interface NamespacePropertyResult {
  updated: string[];
  removed: string[];
  missing: string[];
}

export interface TableMetadataCommitOptions {
  signal?: AbortSignal | undefined;
}

export interface TableMetadataCommitResult {
  metadata: import('../metadata/types.js').TableMetadata;
  metadataLocation: string;
}
