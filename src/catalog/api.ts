import type {
  DeepReadonly,
  LongLike,
  PartitionSpec,
  Schema,
  SchemaInput,
  Snapshot,
  SnapshotReference,
  ValidatedTableMetadata,
} from '../metadata/types.js';
import type { PartitionFieldUpdate } from '../metadata/index.js';
import type {
  CatalogListOptions,
  CatalogOperationOptions,
  CatalogRegisterTableOptions,
  CatalogUnregisterTableResult,
  Namespace,
  NamespacePropertyResult,
  NamespacePropertyUpdate,
  TableIdentifier,
} from './types.js';
import type { AppendFilesOptions, DataFiles, ManifestPaths }
  from '../write/append/index.js';
import type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
} from '../write/delete/index.js';
import type { EqualityDeleteOptions }
  from '../write/delete/equality.js';
import type {
  FileDelta,
  RewriteFilesOptions,
  RowDeltaOptions,
} from '../write/file-delta/index.js';
import type { MergeOptions } from '../write/merge/index.js';
import type { OverwriteFilesOptions } from '../write/overwrite-files.js';
import type { Predicate } from '../predicate/index.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import type { RowUpdate, UpdateOptions } from '../write/update.js';
import type {
  AppendOptions,
  ReplacePartitionsOptions,
  Rows,
} from '../write/index.js';
import type { ViewDefinition, ViewMetadata } from './view.js';
import type { TableDefinitionOptions } from '../metadata/initial-metadata.js';
import type { ColumnScanOptions } from '../scan/planning/options.js';
import type { ColumnBatch } from '../scan/output/index.js';
import type { Row, RowBatchStream, RowStream } from '../rows/index.js';
import type { SchemaEdit } from '../schema-update/index.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import type { WriteOptions } from '../write/control.js';

/** Metadata and scans available on a catalog-backed table. */
export interface ReadableCatalogTable {
  readonly metadata: DeepReadonly<ValidatedTableMetadata>;
  readonly schema: DeepReadonly<Schema>;
  readonly metadataLocation: string | undefined;
  currentSnapshot(): DeepReadonly<Snapshot> | undefined;
  spec(): DeepReadonly<PartitionSpec>;
  properties(): Readonly<Record<string, string>>;
  location(): string;
  uuid(): string | undefined;
  refs(): DeepReadonly<Record<string, SnapshotReference>>;
  refresh(options?: CatalogOperationOptions): Promise<ReadableCatalogTable>;
  scan(options?: CatalogScanOptions): CatalogScan;
  scanColumns(
    options?: CatalogScanOptions,
  ): AsyncIterable<ColumnBatch, unknown, unknown>;
}

/** A catalog-backed table that also supports writes and metadata updates. */
export interface CatalogTable extends ReadableCatalogTable,
  TableWrites<CatalogTable>, TableMetadataUpdates<CatalogTable> {
  refresh(options?: CatalogOperationOptions): Promise<CatalogTable>;
}

export interface PartitionSpecUpdateOptions extends CatalogOperationOptions {
  expectedSpecId?: number | undefined;
  transformResolver?: TransformResolver | undefined;
}

/** Metadata changes that return the table at its updated state. */
export interface TableMetadataUpdates<TTable = CatalogTable> {
  updateSchema(
    schema: SchemaInput | SchemaEdit,
    options?: CatalogOperationOptions,
  ): Promise<TTable>;
  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
    options?: CatalogOperationOptions,
  ): Promise<TTable>;
  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    options?: PartitionSpecUpdateOptions,
  ): Promise<TTable>;
}

/** Scan options supported by both local and REST catalog table handles. */
export type CatalogScanOptions<TRow extends object = Row> = Omit<
  ColumnScanOptions<TRow>,
  'decimalRepresentation' | 'estimateRows'
>;

/** Common row-oriented scan operations available through a catalog handle. */
export interface CatalogScan<TRow extends object = Row>
  extends AsyncIterable<TRow, unknown, unknown> {
  rows(): RowStream<TRow>;
  rowBatches(): RowBatchStream<TRow>;
  where(predicate: Predicate): CatalogScan<TRow>;
  filter(predicate: (row: TRow) => boolean): CatalogScan<TRow>;
  limit(limit: LongLike): CatalogScan<TRow>;
}

/** Row and file operations available on a writable catalog table handle. */
export interface TableWrites<TTable = CatalogTable> {
  append(rows: Rows, options?: AppendOptions): Promise<TTable>;
  appendFiles(data: DataFiles, options?: AppendFilesOptions): Promise<TTable>;
  appendManifests(
    data: ManifestPaths,
    options?: AppendFilesOptions,
  ): Promise<TTable>;
  replacePartitions(
    rows: Rows,
    options?: ReplacePartitionsOptions,
  ): Promise<TTable>;
  overwriteFiles(
    where: Predicate,
    files: DataFiles,
    options?: OverwriteFilesOptions,
  ): Promise<TTable>;
  deleteWhere(
    where: Predicate,
    options?: PredicateDeleteOptions,
  ): Promise<TTable>;
  updateWhere(
    where: Predicate,
    update: RowUpdate,
    options?: UpdateOptions,
  ): Promise<TTable>;
  deletePositions(
    input: Iterable<PositionDelete, unknown, unknown>,
    options?: PositionDeleteOptions,
  ): Promise<TTable>;
  deleteEqual(
    columns: readonly ColumnReference[],
    rows: Rows,
    options?: EqualityDeleteOptions,
  ): Promise<TTable>;
  rowDelta(files: FileDelta, options?: RowDeltaOptions): Promise<TTable>;
  rewriteFiles(
    files: FileDelta,
    options?: RewriteFilesOptions,
  ): Promise<TTable>;
  mergeInto(rows: Rows, options?: MergeOptions): Promise<TTable>;
  removeFiles(
    paths: Iterable<string, unknown, unknown>,
    options?: DeleteOptions,
  ): Promise<TTable>;
  removeDanglingDeletes(options?: DeleteOptions): Promise<TTable>;
}

export interface SupportsNamespaces {
  listNamespaces(
    parent?: Namespace,
    options?: CatalogListOptions,
  ): Promise<Namespace[]>;
  iterateNamespaces?(
    parent?: Namespace,
    options?: CatalogListOptions,
  ): AsyncIterable<Namespace, unknown, unknown>;
  createNamespace(
    namespace: Namespace,
    properties?: Readonly<Record<string, string>>,
    options?: CatalogOperationOptions,
  ): Promise<void>;
  loadNamespace(
    namespace: Namespace,
    options?: CatalogOperationOptions,
  ): Promise<Record<string, string>>;
  updateNamespaceProperties(
    namespace: Namespace,
    change: NamespacePropertyUpdate,
    options?: CatalogOperationOptions,
  ): Promise<NamespacePropertyResult>;
  dropNamespace(
    namespace: Namespace,
    options?: CatalogOperationOptions,
  ): Promise<boolean>;
}

export interface CatalogCreateTableOptions
  extends TableDefinitionOptions, CatalogOperationOptions {
  location?: string | undefined;
}

/** Read-only table discovery and loading. */
export interface TableReaderCatalog<
  TTable extends ReadableCatalogTable = ReadableCatalogTable,
> {
  listTables(
    namespace: Namespace,
    options?: CatalogListOptions,
  ): Promise<TableIdentifier[]>;
  iterateTables?(
    namespace: Namespace,
    options?: CatalogListOptions,
  ): AsyncIterable<TableIdentifier, unknown, unknown>;
  tableExists(
    identifier: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<boolean>;
  loadTable(
    identifier: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<TTable>;
}

export interface TableCatalog<
  TTable extends ReadableCatalogTable = CatalogTable,
> extends TableReaderCatalog<TTable> {
  createTable(
    identifier: TableIdentifier,
    schema: SchemaInput,
    options?: CatalogCreateTableOptions,
  ): Promise<TTable>;
  renameTable(
    from: TableIdentifier,
    to: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<void>;
  /** Returns true when the table is dropped and false when it is absent. */
  dropTable(
    identifier: TableIdentifier,
    options?: DropTableOptions,
  ): Promise<boolean>;
}

/** Optional registration of an existing table's metadata. */
export interface RegisterableCatalog<
  TTable extends ReadableCatalogTable = CatalogTable,
> {
  registerTable(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
    options?: CatalogRegisterTableOptions,
  ): Promise<TTable>;
}

/** Optional removal of a catalog entry while retaining its files. */
export interface UnregisterableCatalog {
  unregisterTable(
    identifier: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<CatalogUnregisterTableResult>;
}

/** Table operations that can be staged in a catalog transaction. */
export interface CatalogTransactionTable {
  append(rows: Rows, options?: AppendOptions): Promise<unknown>;
  updateSchema(schema: SchemaInput | SchemaEdit): void | Promise<unknown>;
  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
  ): void | Promise<unknown>;
  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
  ): void | Promise<unknown>;
}

export interface CatalogTransaction {
  table(identifier: TableIdentifier): CatalogTransactionTable;
}

/** Optional atomic publication of changes to multiple tables. */
export interface TransactionalCatalog {
  transaction(
    identifiers: readonly TableIdentifier[],
    work: (transaction: CatalogTransaction) => void | Promise<void>,
    options?: WriteOptions,
  ): Promise<readonly unknown[]>;
}

/** A catalog view with its metadata and metadata file location. */
export interface CatalogView {
  metadata: ViewMetadata;
  metadataLocation: string;
}

export interface ViewCatalog<TView extends CatalogView = CatalogView> {
  listViews(
    namespace: Namespace,
    options?: CatalogListOptions,
  ): Promise<TableIdentifier[]>;
  iterateViews?(
    namespace: Namespace,
    options?: CatalogListOptions,
  ): AsyncIterable<TableIdentifier, unknown, unknown>;
  viewExists(
    identifier: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<boolean>;
  loadView(
    identifier: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<TView>;
  createView(
    identifier: TableIdentifier,
    definition: ViewDefinition,
    options?: CatalogOperationOptions,
  ): Promise<TView>;
  dropView(
    identifier: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<boolean>;
}

export interface RegisterableViewCatalog<
  TView extends CatalogView = CatalogView,
> {
  registerView(
    identifier: TableIdentifier,
    metadataLocation: string | URL,
    options?: CatalogOperationOptions,
  ): Promise<TView>;
}

export interface RenamableViewCatalog {
  renameView(
    from: TableIdentifier,
    to: TableIdentifier,
    options?: CatalogOperationOptions,
  ): Promise<void>;
}

/** Common table catalog operations. Namespace and view support are opt-in. */
export interface Catalog<TTable extends ReadableCatalogTable = CatalogTable>
  extends TableCatalog<TTable> {}

export interface DropTableOptions extends CatalogOperationOptions {
  purge?: boolean | undefined;
}
