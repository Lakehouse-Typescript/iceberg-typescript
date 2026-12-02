import { join } from 'node:path';
import { IcebergError } from '../errors.js';
import { metadataState } from './iceberg-table.js';
import {
  createLocalMetadata, metadataCodec, openMetadata, type MetadataIdentity,
} from './local/metadata.js';
import type { LocalTransactionState } from './local/transaction.js';
import {
  assertTableUuid,
  type CreateMetadataOptions, type Schema, type TableMetadata,
} from '../metadata/index.js';
import { localFileLocation } from '../metadata/location.js';
import { metastoreDirectory } from '../catalog/sql/location-base.js';
import {
  openLocalTableStore, prepareLocalTableMetadata, syncLocalFiles, tablePath,
  type LocalTableCommitStore, type LocalTableOptions, type LocalTableVersion,
} from './setup.js';
import { LocalTableMaintenance } from './maintenance.js';
import { publishLocalTable } from './local-table-entry.js';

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

export class LocalTable extends LocalTableMaintenance {
  static async create(
    location: string | URL,
    schema: Schema,
    options: CreateMetadataOptions & LocalTableOptions & {
      signal?: AbortSignal | undefined;
    } = {},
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
    return new LocalTable(
      path,
      found.version,
      found.state,
      localFileLocation(found.path),
      undefined,
      undefined,
      found.identity,
      syncFiles,
    );
  }

  static async [openLocalTableStore](
    store: LocalTableCommitStore,
    initial?: LocalTableVersion,
  ): Promise<LocalTable> {
    const { version, state, location } = initial ?? (await store.load());
    return new LocalTable(
      metastoreDirectory(state.location, store.io !== undefined),
      version,
      state,
      location,
      undefined,
      store,
    );
  }

  async refresh(): Promise<LocalTable> {
    const self = this.localTableHandle();
    if (self.stagedTransaction) {
      self.stagedTransaction.files.assertOpen();
      return self.stagedTransaction.current;
    }
    const table = self.store
      ? await LocalTable[openLocalTableStore](self.store)
      : await LocalTable.open(self.directory, {
          durability: self.syncFiles ? 'sync' : 'buffered',
        });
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
  ): LocalTable {
    return new LocalTable(
      directory, version, state, location, transaction, store, identity,
      syncFiles,
    );
  }


  protected override localTableHandle(): LocalTable {
    return this;
  }
}

publishLocalTable(LocalTable);
