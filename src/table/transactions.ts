import { IcebergError } from '../errors.js';
import { LocalCommitUnknownError } from './local/metadata.js';
import { planLocalSnapshotCleanup } from './local/snapshot-cleanup.js';
import { LocalTransactionState } from './local/transaction.js';
import type {
  LocalTransaction,
  LocalTransactionDraft,
} from './local/transaction.js';
import type { TableMetadata } from '../metadata/index.js';
import { type TransactionFiles } from '../commit/transaction-files.js';
import { awaitWithSignal } from '../runtime/abort.js';
import { WriteControl } from '../write/control.js';
import { metastoreDirectory } from '../catalog/sql/locations/base.js';
import type { WriteOptions } from '../write/control.js';
import type { LocalTable } from './local-table.js';
import { metadataState } from './iceberg-table.js';
import { LocalTableStorage } from './storage.js';
import {
  metadataHistory,
  localTableCommit,
  openLocalTableDraft,
  cleanupLocalExpiredFiles,
  localTransactionFiles,
} from './setup.js';

export abstract class LocalTableTransactions extends LocalTableStorage {
  [openLocalTableDraft](
    files: TransactionFiles,
    {
      state,
      creating = false,
    }: { state?: TableMetadata; creating?: boolean } = {},
  ): LocalTransactionDraft {
    const self = this.localTableHandle();
    if (self.stagedTransaction) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Nested local transactions are unsupported',
      );
    }
    const base = structuredClone(self[metadataState]);
    const transaction = new LocalTransactionState(self, files);
    const start = this.createLocalTable(
      state
        ? metastoreDirectory(state.location, self.store?.io !== undefined)
        : self.directory,
      self.metadataVersion,
      state ?? base,
      self.metadataLocation,
      transaction,
      self.store,
      undefined,
      self.syncFiles,
    );
    transaction.current = start;
    return {
      get table() {
        files.assertOpen();
        return transaction.current;
      },
      prepare: () => {
        if (!state && !creating && transaction.current === start) {
          return;
        }
        const result = structuredClone(transaction.current[metadataState]);
        const now = Date.now();
        const updated = result['last-updated-ms'];
        const time = updated > now ? updated : now;
        const retained = new Set(
          result.snapshots?.map((snapshot) => snapshot['snapshot-id']),
        );
        const log = base['snapshot-log'] ?? [];
        result['snapshot-log'] = log.slice(
          log.findLastIndex((entry) => !retained.has(entry['snapshot-id'])) + 1,
        );
        const snapshot = result['current-snapshot-id'];
        if (
          snapshot !== base['current-snapshot-id'] &&
          snapshot != null &&
          snapshot !== -1n
        ) {
          result['snapshot-log'].push({
            'snapshot-id': snapshot,
            'timestamp-ms': time,
          });
        }
        result['last-updated-ms'] = time;
        result['metadata-log'] = creating
          ? []
          : metadataHistory(base, self.metadataLocation, result);
        const commit = localTableCommit(
          result,
          creating ? self.metadataVersion : self.metadataVersion + 1,
        );
        if (transaction.imports.pending) {
          commit.imports = transaction.imports;
        }
        return commit;
      },
      planExpiry: (state, peers) =>
        planLocalSnapshotCleanup(
          transaction.snapshotCleanups,
          state,
          self.metadataLocation,
          peers,
          self.store?.io,
        ),
    };
  }

  async transaction(
    work: (transaction: LocalTransaction) => void | Promise<void>,
    options: WriteOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const control = new WriteControl(options);
    control.signal?.throwIfAborted();
    const files = localTransactionFiles(control.fileIO(self.io));
    const draft = self[openLocalTableDraft](files);
    let committed: TableMetadata | undefined;
    try {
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
        return self;
      }
      const expiredFiles = await draft.planExpiry(commit.state);
      try {
        const published = await self.publish(commit, undefined, control);
        committed = commit.state;
        await published[cleanupLocalExpiredFiles](expiredFiles);
        return published;
      } catch (error) {
        if (
          error instanceof LocalCommitUnknownError &&
          !control.failedBeforeCommit(error)
        ) {
          committed = commit.state;
        }
        throw error;
      }
    } finally {
      files.close();
      await files.cleanup(committed);
    }
  }
}
