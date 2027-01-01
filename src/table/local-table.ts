import { dirname, isAbsolute, join } from 'node:path';
import { localFilePaths } from '../io/local/path.js';
import {
  storageLocationIdentity,
} from '../io/locations/storage-location.js';
import {
  assertDefinedSchema, type FieldDefinition, type SchemaWithRow,
} from '../metadata/schema/define-schema.js';
import { bindTable, type BoundTable } from './bind-table.js';
import type { AppendOptions } from '../write/index.js';
import { IcebergError } from '../errors.js';
import { metadataState } from './iceberg-table.js';
import {
  createLocalMetadata, metadataCodec, openMetadata, type MetadataIdentity,
} from './local/metadata.js';
import type { LocalTransactionState } from './local/transaction.js';
import {
  assertTableUuid,
  type CreateMetadataOptions, type DeepReadonly, type Schema,
  type TableMetadata,
} from '../metadata/index.js';
import { freezeOwnedSnapshot } from '../metadata/snapshot/frozen.js';
import { hasLocationScheme, localFileLocation } from '../metadata/location.js';
import { metastoreDirectory } from '../catalog/sql/locations/base.js';
import {
  openLocalTableStore, prepareLocalTableMetadata, syncLocalFiles, tablePath,
  type LocalTableCommitStore, type LocalTableOptions, type LocalTableVersion,
} from './setup.js';
import { LocalTableStorage } from './storage.js';
import { LocalTableTransactions } from './transactions.js';
import { LocalTableWrites } from './writes.js';
import { LocalTableRowChanges } from './row-changes.js';
import { LocalTableStatistics } from './statistics.js';
import { LocalTableEvolution } from './evolution.js';
import { LocalTableRefs } from './refs.js';
import { LocalTableMaintenance } from './maintenance.js';
import {
  assertLocalTableInternal,
  localTableInternalBrand,
  type LocalTableInternal,
} from './local-table-internal.js';

export type { AppendOptions, ReplacePartitionsOptions }
  from '../write/index.js';
export type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
  RowDeleteOptions,
} from '../write/delete/index.js';
export {
  CommitConflictError,
  LocalCommitUnknownError,
} from './local/metadata.js';
export { IcebergTable } from './iceberg-table.js';
export {
  cleanupLocalExpiredFiles,
  localTransactionFiles,
  openLocalTableDraft,
  openLocalTableStore,
  prepareLocalTableMetadata,
} from './setup.js';
export type {
  LocalTableCommitStore,
  LocalTableOptions,
  LocalTableVersion,
} from './setup.js';

export function openStoredLocalTable(
  store: LocalTableCommitStore,
  initial?: LocalTableVersion,
): Promise<LocalTable> {
  return LocalTable[openLocalTableStore](store, initial);
}

type InternalCapabilityMethod =
  | 'writeRows'
  | 'commitContent'
  | 'applyRowChange'
  | 'registerLocalStatistics'
  | 'updateRefs'
  | 'commitRefs'
  | 'prepareExpiration';
type PublicMethods<T> = Pick<T, Exclude<keyof T, InternalCapabilityMethod>>;
type LocalTableCapabilities =
  & PublicMethods<LocalTableTransactions>
  & PublicMethods<LocalTableWrites>
  & PublicMethods<LocalTableRowChanges>
  & PublicMethods<LocalTableStatistics>
  & PublicMethods<LocalTableEvolution>
  & PublicMethods<LocalTableRefs>
  & PublicMethods<LocalTableMaintenance>;

export type CreateLocalTableOptions =
  CreateMetadataOptions & LocalTableOptions & {
    signal?: AbortSignal | undefined;
  };

/**
 * Appends retain the declared input shape. Refresh and evolution return a
 * dynamic handle.
 */
export interface CreatedLocalTable<TRow extends object> extends LocalTable {
  append(
    rows: Iterable<TRow, unknown, unknown> |
      AsyncIterable<TRow, unknown, unknown>,
    options?: AppendOptions,
  ): Promise<CreatedLocalTable<TRow>>;
}

function ownsLocation(directory: string, state: TableMetadata): boolean {
  const { location } = state;
  if (!isAbsolute(location) && !hasLocationScheme(location)) {
    return true;
  }
  const [root] = localFilePaths(location);
  if (root === directory || (root && storageLocationIdentity(root) ===
      storageLocationIdentity(directory))) {
    return true;
  }
  // updateLocation keeps the metadata chain in the original directory.
  // A directory copy still names that original chain, not the copy.
  const last = state['metadata-log']?.at(-1)?.['metadata-file'];
  const previous = last && localFilePaths(last)[0];
  return !!previous && storageLocationIdentity(dirname(previous)) ===
    storageLocationIdentity(join(directory, 'metadata'));
}

// Capability methods are installed on this prototype after the class body.
// oxlint-disable-next-line typescript/no-unsafe-declaration-merging
export class LocalTable extends LocalTableStorage {
  readonly supportsEqualSignedZeroMergeKeys = true;
  #locationPolicy: 'auto' | 'read-only' | 'explicit' = 'auto';

  static create<TRow extends object>(
    location: string | URL,
    schema: SchemaWithRow<TRow>,
    options?: CreateLocalTableOptions,
  ): Promise<CreatedLocalTable<TRow>>;
  static create(
    location: string | URL,
    schema: Schema | DeepReadonly<Schema>,
    options?: CreateLocalTableOptions,
  ): Promise<LocalTable>;
  static async create(
    location: string | URL,
    schema: Schema | DeepReadonly<Schema>,
    options: CreateLocalTableOptions = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const syncFiles = syncLocalFiles(options);
    const path = tablePath(location);
    const root = join(path, 'metadata');
    const { state: normalized, contents } = prepareLocalTableMetadata(
      localFileLocation(path),
      schema,
      options,
      true,
    );
    const codec = metadataCodec(normalized.properties);
    const { location: metadataLocation, identity } = await createLocalMetadata(
      root,
      contents,
      codec,
      normalized,
      syncFiles,
      options.signal,
    );
    return new LocalTable(
      path,
      1,
      normalized,
      metadataLocation,
      undefined,
      undefined,
      identity,
      syncFiles,
    );
  }

  /** Create a local table with typed reads and writes from the first row. */
  static async createBound<
    TRow extends object, Fields extends readonly FieldDefinition[],
  >(
    location: string | URL,
    schema: SchemaWithRow<TRow, Fields>,
    options: CreateLocalTableOptions = {},
  ): Promise<BoundTable<LocalTable, TRow, Fields>> {
    // Validate the binding before publishing table metadata.
    assertDefinedSchema(schema);
    const table: LocalTable = await LocalTable.create(
      location, schema, options,
    );
    return bindTable(table, schema);
  }

  /** Open a local table and check the declared fields against its schema. */
  static async openBound<
    TRow extends object, Fields extends readonly FieldDefinition[],
  >(
    location: string | URL,
    schema: SchemaWithRow<TRow, Fields>,
    options: LocalTableOptions = {},
  ): Promise<BoundTable<LocalTable, TRow, Fields>> {
    return bindTable(await LocalTable.open(location, options), schema);
  }

  static async open(
    location: string | URL,
    options: LocalTableOptions = {},
  ): Promise<LocalTable> {
    const syncFiles = syncLocalFiles(options);
    const path = tablePath(location);
    const found = await openMetadata(join(path, 'metadata'));
    if (!found) {
      throw new IcebergError(
        'CATALOG_NOT_FOUND',
        `No Iceberg table at ${path}`,
      );
    }
    const table = new LocalTable(
      path,
      found.version,
      found.state,
      localFileLocation(found.path),
      undefined,
      undefined,
      found.identity,
      syncFiles,
    );
    if (options.allowLocationMismatch === true) {
      table.#locationPolicy = 'explicit';
    } else if (!ownsLocation(path, found.state)) {
      table.#locationPolicy = 'read-only';
    }
    return table;
  }

  static async [openLocalTableStore](
    store: LocalTableCommitStore,
    initial?: LocalTableVersion,
  ): Promise<LocalTable> {
    const { version, state, location } = initial ?? (await store.load());
    return new LocalTable(
      metastoreDirectory(state.location, store.io !== undefined),
      version,
      freezeOwnedSnapshot(state),
      location,
      undefined,
      store,
    );
  }

  async refresh(
    options: { signal?: AbortSignal | undefined } = {},
  ): Promise<LocalTable> {
    options.signal?.throwIfAborted();
    const self = this;
    assertLocalTableInternal(self);
    if (self.stagedTransaction) {
      self.stagedTransaction.files.assertOpen();
      return self.stagedTransaction.current;
    }
    const table = self.store
      ? await LocalTable[openLocalTableStore](self.store)
      : await LocalTable.open(self.directory, {
          durability: self.syncFiles ? 'sync' : 'buffered',
          allowLocationMismatch: this.#locationPolicy === 'explicit',
        });
    options.signal?.throwIfAborted();
    assertTableUuid(table[metadataState], self[metadataState]['table-uuid']);
    return table;
  }

  protected override createLocalTable(
    directory: string,
    version: number,
    state: TableMetadata,
    location: string,
    transaction?: LocalTransactionState,
    store?: LocalTableCommitStore,
    identity?: MetadataIdentity,
    syncFiles?: boolean,
  ): LocalTableInternal {
    const table = new LocalTable(
      directory, version, state, location, transaction, store, identity,
      syncFiles,
    );
    assertLocalTableInternal(table);
    return table;
  }


  protected override localTableHandle(): LocalTableInternal {
    assertLocalTableInternal(this);
    if (this.#locationPolicy === 'read-only') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Read-only directory ${this.directory} has a different table ` +
          `location (${this[metadataState].location}). Only set ` +
          'allowLocationMismatch if writes there are intended.',
      );
    }
    return this;
  }
}

export interface LocalTable extends LocalTableCapabilities {}

const localTableCapabilities = [
  LocalTableTransactions,
  LocalTableWrites,
  LocalTableRowChanges,
  LocalTableStatistics,
  LocalTableEvolution,
  LocalTableRefs,
  LocalTableMaintenance,
];

for (const capability of localTableCapabilities) {
  for (const key of Reflect.ownKeys(capability.prototype)) {
    if (
      key === 'constructor' ||
      Object.prototype.hasOwnProperty.call(LocalTable.prototype, key)
    ) {
      continue;
    }
    const descriptor = Object.getOwnPropertyDescriptor(
      capability.prototype,
      key,
    );
    if (descriptor) {
      Object.defineProperty(LocalTable.prototype, key, descriptor);
    }
  }
}

Object.defineProperty(LocalTable.prototype, localTableInternalBrand, {
  value: true,
});
