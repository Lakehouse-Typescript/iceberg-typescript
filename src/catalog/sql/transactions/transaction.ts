import { recoverLegacySpecs } from '../../../manifests/legacy-specs.js';
import type { MetastoreCreateTableOptions } from '../types.js';
import type { CatalogObjectKey as TableKey } from '../catalog/identifiers.js';
import {
  catalogCommitConflictError,
  catalogAggregateError,
  catalogError,
  withIcebergErrorCode,
} from '../../errors.js';
import {
  LocalCommitUnknownError,
  metadataCleanupEnabled,
  metadataCodec,
} from '../../../table/local/metadata.js';
import type {
  Schema,
  TableMetadata,
} from '../../../metadata/index.js';
import type { MetadataHistoryChange } from '../maintenance/retention.js';
import { metastoreObjectLocation } from '../locations/location.js';
import { stageMetastoreMetadata } from '../catalog/metadata.js';
import type { TableIdentifier } from '../../types.js';
import { localFileIO } from '../../../io/local/file-io.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import type {
  LocalTableCommit,
  LocalTransaction,
} from '../../../table/local/transaction.js';
import { planTableReplacement } from '../../replace-table.js';
import {
  cleanupLocalExpiredFiles,
  LocalTable,
  localTransactionFiles,
  openLocalTableDraft,
  openLocalTableStore,
  openStoredLocalTable,
  prepareLocalTableMetadata,
} from '../../../table/local-table.js';
import type { LocalTableCommitStore } from '../../../table/local-table.js';
import { metadataState } from '../../../table/iceberg-table.js';
import { cleanupFiles } from '../../../write/index.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
import { WriteControl } from '../../../write/control.js';
import type { WriteOptions } from '../../../write/control.js';


export interface MetastoreTransaction {
  table(identifier: TableIdentifier): LocalTable;
}
export interface TransactionTable {
  key: TableKey;
  store: LocalTableCommitStore;
}

export interface TransactionPointer {
  key: TableKey;
  location: string | undefined;
}

export interface TransactionPointerUpdate extends TransactionPointer {
  location: string;
  tableLocation?: string;
  metadata?: TableMetadata;
  expected: string | undefined;
  change?: MetadataHistoryChange;
  properties?: Readonly<Record<string, string>> | undefined;
}

export interface MetastoreTransactionCatalog {
  name: string;
  io: WritableFileIO;
  key(id: TableIdentifier): TableKey;
  store(key: TableKey): LocalTableCommitStore;
  exists(key: TableKey): boolean | Promise<boolean>;
  load(
    tables: readonly TransactionTable[],
  ): Promise<(TransactionTable & { table: LocalTable })[]>;
  stage(
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: TableMetadata,
  ): Promise<string>;
  publish(
    expected: readonly TransactionPointer[],
    updates: readonly TransactionPointerUpdate[],
  ): void | Promise<void>;
  isUnknownOutcome(error: unknown): boolean;
  cleanupHistory(
    changes: readonly MetadataHistoryChange[],
    retained: TableMetadata[],
  ): Promise<void>;
}

export type MetastoreTableTransactionMode =
  'create' | 'replace' | 'create-or-replace';

interface MetastoreReplacementCatalog {
  store: LocalTableCommitStore;
  warehouse: string;
  defaultLocation: string;
  identifier: TableIdentifier;
  name: 'PostgreSQL' | 'SQLite';
  customStorage: boolean;
  mode: MetastoreTableTransactionMode;
  tableExists(): string | undefined | Promise<string | undefined>;
  viewExists(): string | undefined | Promise<string | undefined>;
  publishCreate(
    commit: LocalTableCommit,
    beforeCommit: () => Promise<void>,
  ): Promise<string>;
}

async function loadMetastoreReplacement(
  catalog: MetastoreReplacementCatalog,
): Promise<LocalTable | undefined> {
  if (catalog.mode === 'replace') {
    return openStoredLocalTable(catalog.store);
  }
  if (await catalog.tableExists()) {
    if (catalog.mode === 'create') {
      throw catalogCommitConflictError(
        `A ${catalog.name} table already exists`, 'CATALOG_ALREADY_EXISTS',
      );
    }
    return openStoredLocalTable(catalog.store);
  }
  if (await catalog.viewExists()) {
    throw catalogCommitConflictError(
      `A ${catalog.name} view already exists`, 'CATALOG_ALREADY_EXISTS',
    );
  }
}

export async function commitMetastoreReplacement(
  catalog: MetastoreReplacementCatalog,
  input: Schema,
  work: (transaction: LocalTransaction) => void | Promise<void>,
  options: MetastoreCreateTableOptions,
  writeOptions: WriteOptions,
): Promise<LocalTable> {
  const control = new WriteControl(writeOptions);
  control.signal?.throwIfAborted();
  const schema = structuredClone(input);
  const { location, ...createOptions } = options;
  const settings = structuredClone(createOptions);
  const target = location === undefined ? undefined : metastoreObjectLocation(
    catalog.warehouse, catalog.identifier, catalog.customStorage, location,
  );
  const defaultLocation = catalog.defaultLocation;
  const existing = await awaitWithSignal(
    loadMetastoreReplacement(catalog), control.signal,
  );
  const previous = existing?.[metadataState];
  const io = catalog.store.io ?? localFileIO;
  const files = localTransactionFiles(control.fileIO(io));
  let preview: string | undefined;
  let committed: TableMetadata | undefined;
  try {
    let base = existing;
    let state: TableMetadata;
    if (base) {
      const metadata = await recoverLegacySpecs(
        io, base[metadataState], {
        signal: control.signal, verifyDefault: true,
        },
      );
      state = planTableReplacement(
        metadata, schema, settings, target ?? metadata.location,
      );
    } else {
      const prepared = prepareLocalTableMetadata(
        target ?? defaultLocation, schema, settings,
      );
      state = prepared.state;
      preview = await stageMetastoreMetadata(
        0,
        prepared.contents,
        metadataCodec(state.properties),
        state,
        io,
        catalog.warehouse,
      );
      base = await LocalTable[openLocalTableStore](catalog.store, {
        location: preview,
        state,
        version: 0,
      });
    }
    const draft = base[openLocalTableDraft](files, {
      state,
      creating: !existing,
    });
    control.signal?.throwIfAborted();
    await awaitWithSignal(
      work({
        get table() {
          return draft.table;
        },
      }),
      control.signal,
    );
    control.signal?.throwIfAborted();
    files.close();
    const commit = draft.prepare();
    if (!commit) {
      throw catalogError(
        'INTERNAL_ERROR',
        'Missing staged table replacement',
      );
    }
    const expired = await draft.planExpiry(commit.state);
    const beforeCommit = () => control.committing();
    let location: string;
    try {
      location = existing
        ? await catalog.store.commit(
            existing.metadataLocation,
            commit.version,
            commit.contents,
            commit.codec,
            commit.state,
            metadataCleanupEnabled(commit.state) ? previous : undefined,
            beforeCommit,
          )
        : await catalog.publishCreate(commit, beforeCommit);
      committed = commit.state;
    } catch (error) {
      if (
        error instanceof LocalCommitUnknownError &&
        !control.failedBeforeCommit(error)
      ) {
        committed = commit.state;
      }
      throw error;
    }
    const published = await LocalTable[openLocalTableStore](catalog.store, {
      location,
      state: commit.state,
      version: commit.version,
    });
    await published[cleanupLocalExpiredFiles](expired);
    return published;
  } finally {
    files.close();
    if (preview !== undefined) {
      await cleanupFiles(io, [preview]);
    }
    await files.cleanup(committed);
  }
}

interface TransactionChange extends TransactionTable {
  index: number;
  table: LocalTable;
  commit: LocalTableCommit;
  expiration: string[];
}

interface TransactionPublication extends TransactionChange {
  pointer: TransactionPointerUpdate;
}

async function stageTransactionChanges(
  catalog: MetastoreTransactionCatalog,
  changes: readonly TransactionChange[],
  staged: string[],
  signal: AbortSignal | undefined,
): Promise<TransactionPublication[]> {
  const publications: TransactionPublication[] = [];
  for (const change of changes) {
    signal?.throwIfAborted();
    const { commit, key, table } = change;
    const location = await catalog.stage(
      commit.version,
      commit.contents,
      commit.codec,
      commit.state,
    );
    staged.push(location);
    publications.push({
      ...change,
      pointer: {
        key,
        expected: table.metadataLocation,
        location,
        metadata: commit.state,
        change: {
          before: table[metadataState],
          after: commit.state,
        },
        properties: table.metadata.properties,
      },
    });
  }
  return publications;
}

async function completeTransactionCleanup(
  catalogName: string,
  publications: readonly TransactionPublication[],
  published: LocalTable[],
): Promise<void> {
  const cleaned = await Promise.allSettled(
    publications.map(
      async ({ index, commit, store, pointer, expiration }) => {
        const table = await LocalTable[openLocalTableStore](store, {
          version: commit.version,
          state: commit.state,
          location: pointer.location,
        });
        published[index] = table;
        await table[cleanupLocalExpiredFiles](expiration);
      },
    ),
  );
  const failures = cleaned.flatMap((result): unknown[] =>
    result.status === 'rejected' ? [result.reason] : [],
  );
  if (failures.length === 1) {
    throw failures[0];
  }
  if (failures.length) {
    throw withIcebergErrorCode(
      catalogAggregateError(
        failures,
        catalogName +
          ' transaction committed but snapshot file cleanup did not finish',
      ),
      'SNAPSHOT_CLEANUP_INCOMPLETE',
    );
  }
}

export async function commitMetastoreTransaction(
  ids: readonly TableIdentifier[],
  work: (transaction: MetastoreTransaction) => void | Promise<void>,
  options: WriteOptions,
  catalog: MetastoreTransactionCatalog,
): Promise<LocalTable[]> {
  const control = new WriteControl(options);
  control.signal?.throwIfAborted();
  const keys = ids.map((id) => catalog.key(id));
  if (new Set(keys.map((key) => JSON.stringify(key))).size !== keys.length) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'A table cannot be declared twice in a ' + catalog.name + ' transaction',
    );
  }
  const tables = await awaitWithSignal(
    catalog.load(keys.map((key) => ({ key, store: catalog.store(key) }))),
    control.signal,
  );
  const pointers = tables.map(({ key, table }) => ({
    key,
    location: table.metadataLocation,
  }));
  const files = localTransactionFiles(control.fileIO(catalog.io));
  const drafts = tables.map((target) => ({
    ...target,
    draft: target.table[openLocalTableDraft](files),
  }));
  const byKey = new Map(
    drafts.map(({ key, draft }) => [JSON.stringify(key), draft]),
  );
  const staged: string[] = [];
  let retain = false;
  let finalStates: TableMetadata[] = [];
  try {
    control.signal?.throwIfAborted();
    await awaitWithSignal(
      work({
        table: (id) => {
          files.assertOpen();
          const draft = byKey.get(JSON.stringify(catalog.key(id)));
          if (!draft) {
            throw catalogError(
              'INVALID_ARGUMENT',
              'Table was not declared in the ' + catalog.name + ' transaction',
            );
          }
          return draft.table;
        },
      }),
      control.signal,
    );
    control.signal?.throwIfAborted();
    files.close();
    const prepared = drafts.map((target) => ({
      ...target,
      commit: target.draft.prepare(),
    }));
    const published = tables.map(({ table }) => table);
    if (!prepared.some(({ commit }) => commit)) {
      return published;
    }
    const states = prepared.map(({ table, commit }) => ({
      state: commit?.state ?? table[metadataState],
      location: table.metadataLocation,
    }));
    finalStates = states.map(({ state }) => state);
    const changes = await Promise.all(
      prepared.flatMap(({ commit, ...target }, index) => {
        if (!commit) {
          return [];
        }
        return [
          target.draft
            .planExpiry(
              commit.state,
              states.filter((_, peer) => peer !== index),
            )
            .then((expiration) => ({ ...target, index, commit, expiration })),
        ];
      }),
    );
    const publications = await stageTransactionChanges(
      catalog, changes, staged, control.signal,
    );
    await control.committing();
    try {
      await catalog.publish(
        pointers,
        publications.map(({ pointer }) => pointer),
      );
      retain = true;
    } catch (error) {
      retain = catalog.isUnknownOutcome(error);
      throw error;
    }

    await catalog.cleanupHistory(
      changes.flatMap(({ table, commit }) =>
        metadataCleanupEnabled(commit.state)
          ? [{
            before: table[metadataState],
            after: commit.state,
          }]
          : [],
      ),
      finalStates,
    );
    await completeTransactionCleanup(catalog.name, publications, published);
    return published;
  } finally {
    files.close();
    if (!retain) {
      await cleanupFiles(catalog.io, staged);
    }
    await files.cleanup(...(retain ? finalStates : []));
  }
}
