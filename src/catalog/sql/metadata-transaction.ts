import { IcebergError } from '../../errors.js';
import {
  CommitConflictError,
  metadataCleanupEnabled,
} from '../../table/local/metadata.js';
import { nextMetadataTimestamp } from '../../metadata/values.js';
import type { TableMetadata } from '../../metadata/types.js';
import { localTableCommit, metadataHistory } from '../../table/setup.js';
import { metadataState } from '../../table/iceberg-table.js';
import { cleanupFiles } from '../../write/index.js';
import { awaitWithSignal } from '../../runtime/abort.js';
import { WriteControl } from '../../write/control.js';
import type { WriteOptions } from '../../write/control.js';
import type { MetastoreTableMetadataChange } from './types.js';
import type {
  MetastoreTransactionCatalog,
  TransactionPointerUpdate,
  TransactionTable,
} from './transaction.js';

type LoadedTransactionTable =
  Awaited<ReturnType<MetastoreTransactionCatalog['load']>>[number];

interface PreparedMetadataChange {
  key: TransactionTable['key'];
  store: TransactionTable['store'];
  table?: LoadedTransactionTable['table'];
  commit: ReturnType<typeof localTableCommit>;
}

async function prepareMetadataChange(
  target: LoadedTransactionTable,
  change: MetastoreTableMetadataChange,
  signal: AbortSignal | undefined,
): Promise<PreparedMetadataChange> {
  const current = await awaitWithSignal(target.store.load(), signal);
  if (
    current.location !== change.expectedMetadataLocation ||
    String(target.table.metadataLocation) !== current.location
  ) {
    throw new CommitConflictError(
      'Table metadata changed before the transaction commit',
    );
  }
  if (
    current.state['table-uuid'] !== undefined &&
    current.state['table-uuid'] !== change.metadata['table-uuid']
  ) {
    throw new CommitConflictError(
      'Table UUID changed before the transaction commit',
      'COMMIT_BASE_REPLACED',
    );
  }
  const state: TableMetadata = {
    ...change.metadata,
    'last-updated-ms': nextMetadataTimestamp(
      current.state['last-updated-ms'],
      change.metadata['last-updated-ms'],
    ),
    'metadata-log': metadataHistory(
      current.state,
      current.location,
      change.metadata,
    ),
  };
  return {
    key: target.key,
    store: target.store,
    table: target.table,
    commit: localTableCommit(state, current.version + 1),
  };
}

async function prepareCreatedMetadataChange(
  change: MetastoreTableMetadataChange,
  key: TransactionTable['key'],
  store: TransactionTable['store'],
  catalog: MetastoreTransactionCatalog,
): Promise<PreparedMetadataChange> {
  if (await catalog.exists(key)) {
    throw new CommitConflictError(
      'Table already exists', 'CATALOG_ALREADY_EXISTS',
    );
  }
  return {
    key,
    store,
    commit: localTableCommit(change.metadata, 0),
  };
}

async function stageMetadataChanges(
  catalog: MetastoreTransactionCatalog,
  prepared: readonly PreparedMetadataChange[],
  staged: string[],
  signal: AbortSignal | undefined,
): Promise<TransactionPointerUpdate[]> {
  const updates: TransactionPointerUpdate[] = [];
  for (const change of prepared) {
    signal?.throwIfAborted();
    const { commit, key, table } = change;
    const location = await catalog.stage(
      commit.version,
      commit.contents,
      commit.codec,
      commit.state,
    );
    staged.push(location);
    updates.push({
      key,
      expected: table ? String(table.metadataLocation) : undefined,
      location,
      tableLocation: commit.state.location,
      metadata: commit.state,
      ...(table && {
        change: {
          before: table[metadataState],
          after: commit.state,
        },
      }),
      properties: table?.metadata.properties ?? commit.state.properties,
    });
  }
  return updates;
}

export async function commitMetastoreMetadataTransaction(
  changes: readonly MetastoreTableMetadataChange[],
  options: Pick<WriteOptions, 'signal'>,
  catalog: MetastoreTransactionCatalog,
): Promise<void> {
  const control = new WriteControl(options);
  control.signal?.throwIfAborted();
  if (!changes.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Choose at least one table change',
    );
  }
  const keys = changes.map(({ identifier }) => catalog.key(identifier));
  if (new Set(keys.map((key) => JSON.stringify(key))).size !== keys.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A table cannot be declared twice in a ' + catalog.name + ' transaction',
    );
  }
  const existing = changes.flatMap((change, index) => {
    if (change.expectedMetadataLocation === undefined) {
      return [];
    }
    const key = keys[index];
    if (key === undefined) {
      throw new IcebergError(
        'INTERNAL_ERROR', 'Missing catalog key for metadata change',
      );
    }
    return [{ key, store: catalog.store(key) }];
  });
  const tables = await awaitWithSignal(
    catalog.load(existing.map(({ key, store }) => ({ key, store }))),
    control.signal,
  );
  const tableByKey = new Map(
    tables.map((target) => [JSON.stringify(target.key), target]),
  );
  const prepared = await Promise.all(changes.map(async (change) => {
    control.signal?.throwIfAborted();
    const key = catalog.key(change.identifier);
    if (change.expectedMetadataLocation === undefined) {
      return prepareCreatedMetadataChange(
        change, key, catalog.store(key), catalog,
      );
    }
    const target = tableByKey.get(JSON.stringify(key));
    if (!target) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Missing table change in metadata transaction',
      );
    }
    return prepareMetadataChange(target, change, control.signal);
  }));
  const pointers = prepared.map(({ key, table }) => ({
    key,
    location: table ? String(table.metadataLocation) : undefined,
  }));
  const staged: string[] = [];
  let retain = false;
  try {
    const updates = await stageMetadataChanges(
      catalog, prepared, staged, control.signal,
    );
    await control.committing();
    try {
      await catalog.publish(pointers, updates);
      retain = true;
    } catch (error) {
      retain = catalog.isUnknownOutcome(error);
      throw error;
    }
    const finalStates = prepared.map(({ commit }) => commit.state);
    const cleanup = prepared.flatMap(({ table, commit }) =>
      table && metadataCleanupEnabled(commit.state)
        ? [{ before: table[metadataState], after: commit.state }]
        : [],
    );
    await catalog.cleanupHistory(cleanup, finalStates);
  } finally {
    if (!retain) {
      await cleanupFiles(catalog.io, staged);
    }
  }
}
