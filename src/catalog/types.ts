export type Namespace = readonly string[];
export interface TableIdentifier {
  namespace: Namespace;
  name: string;
}

export interface ListTablesOptions {
  signal?: AbortSignal | undefined;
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
