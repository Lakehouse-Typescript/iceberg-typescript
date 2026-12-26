import { isAbsolute, join } from 'node:path';
import {
  metadataCommitRetryPolicy,
  noCommitRetry,
  retryCommitConflicts,
  type WaitForCommitRetry,
} from '../commit/retry.js';
import {
  hasLegacyInlineSpecs,
  recoverLegacySpecs,
} from '../manifests/legacy-specs.js';
import { IcebergTable, metadataState } from './iceberg-table.js';
import {
  bufferedLocalFileIO,
  isLocalFileIO,
  localFileIO,
} from '../io/local/file-io.js';
import {
  hasLocationScheme,
  literalHadoopPath,
  localFileLocation,
} from '../metadata/location.js';
import {
  CommitConflictError,
  commitMetadata,
  metadataCleanupEnabled,
  metadataCodec,
} from './local/metadata.js';
import type { MetadataIdentity } from './local/metadata.js';
import type {
  LocalTableCommit,
  LocalTransactionState,
} from './local/transaction.js';
import { nextMetadataTimestamp } from '../metadata/schema/values.js';
import type { TableMetadata } from '../metadata/index.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import { type WriteControl } from '../write/control.js';
import {
  metastoreDirectory,
  metastoreLocation,
  metastoreMetadataRoot,
} from '../catalog/sql/locations/base.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableInternal } from './local-table-internal.js';
import { metadataHistory, localTableCommit } from './setup.js';
import type { LocalTableCommitStore } from './setup.js';

export abstract class LocalTableStorage extends IcebergTable {
  declare protected readonly io: WritableFileIO;
  private writeBaseSource?: LocalTable;
  protected abstract localTableHandle(): LocalTableInternal;
  protected abstract createLocalTable(
    directory: string,
    version: number,
    state: TableMetadata,
    location: string,
    transaction?: LocalTransactionState,
    store?: LocalTableCommitStore,
    identity?: MetadataIdentity,
    syncFiles?: boolean,
  ): LocalTableInternal;

  protected constructor(
    readonly directory: string,
    readonly metadataVersion: number,
    state: TableMetadata,
    location: string,
    protected readonly stagedTransaction?: LocalTransactionState,
    protected readonly store?: LocalTableCommitStore,
    private readonly metadataIdentity?: MetadataIdentity,
    protected readonly syncFiles = true,
  ) {
    super(
      stagedTransaction?.files.io ??
        store?.io ??
        (syncFiles ? localFileIO : bufferedLocalFileIO),
      state,
      location,
    );
  }

  protected writeBase(signal?: AbortSignal): Promise<TableMetadata> {
    signal?.throwIfAborted();
    return recoverLegacySpecs(this.io, this[metadataState], {
      signal,
      verifyDefault: true,
    });
  }

  protected retryWriteCommit<T>(
    this: LocalTableInternal,
    waitForRetry: WaitForCommitRetry,
    prepare: (table: LocalTableInternal, attempt: number) => Promise<T>,
    commit: (
      table: LocalTableInternal,
      prepared: T,
    ) => Promise<LocalTableInternal>,
    control?: WriteControl,
    initial?: TableMetadata,
  ): Promise<LocalTableInternal> {
    return retryCommitConflicts(
      this,
      waitForRetry,
      async (table, attempt) => {
        table.localTableHandle();
        const state =
          (attempt === 0 ? initial : undefined) ??
          (await table.writeBase(control?.signal));
        const writable =
          state === table[metadataState]
            ? table
            : table.createLocalTable(
                table.directory,
                table.metadataVersion,
                state,
                table.metadataLocation,
                table.stagedTransaction,
                table.store,
                table.metadataIdentity,
                table.syncFiles,
              );
        if (writable !== table) {
          // The transaction still owns the original handle.
          writable.writeBaseSource = table;
        }
        return { writable, prepared: await prepare(writable, attempt) };
      },
      async (table, { writable, prepared }) => {
        const result = await commit(writable, prepared);
        return result === writable ? table : result;
      },
      control,
    );
  }

  protected metadataArtifactLocation(
    this: LocalTableInternal,
    state: TableMetadata,
  ): string {
    const location = this.writeLocation(state);
    const root = metastoreMetadataRoot(
      { ...state, location },
      this.store?.io !== undefined,
    );
    // Preserve Hadoop's literal spelling when the table uses it as well.
    return isAbsolute(root) && literalHadoopPath(location) !== undefined
      ? localFileLocation(root)
      : metastoreLocation(root);
  }

  protected writeLocation(
    this: LocalTableInternal,
    state: TableMetadata,
  ): string {
    const { location } = state;
    return hasLocationScheme(location) || isAbsolute(location)
      ? location
      : localFileLocation(this.directory);
  }

  protected async save(
    this: LocalTableInternal,
    base: TableMetadata,
    persistSnapshot?: () => Promise<void>,
    control?: WriteControl,
  ): Promise<LocalTableInternal> {
    if (hasLegacyInlineSpecs(base)) {
      base = await recoverLegacySpecs(this.io, base, {
        signal: control?.signal,
        verifyDefault: true,
      });
    }
    const commit = localTableCommit(base, this.metadataVersion + 1);
    if (this.stagedTransaction) {
      await persistSnapshot?.();
      control?.signal?.throwIfAborted();
      const transaction = this.stagedTransaction;
      transaction.files.assertOpen();
      if (transaction.current !== (this.writeBaseSource ?? this)) {
        throw new CommitConflictError(
          'The transaction table changed during the operation',
        );
      }
      const staged = this.createLocalTable(
        this.directory,
        this.metadataVersion,
        commit.state,
        this.metadataLocation,
        transaction,
        this.store,
        undefined,
        this.syncFiles,
      );
      if (control?.imports) {
        transaction.imports.merge(control.imports);
      }
      transaction.current = staged;
      return staged;
    }
    return this.publish(commit, persistSnapshot, control);
  }

  protected async publish(
    this: LocalTableInternal,
    { state, version, contents, codec, imports }: LocalTableCommit,
    persistSnapshot?: () => Promise<void>,
    control?: WriteControl,
  ): Promise<LocalTableInternal> {
    const beforeCommit = control && (() => control.committing());
    if (this.store) {
      const pending =
        isLocalFileIO(this.io) && persistSnapshot
          ? persistSnapshot().then(
              () => undefined,
              (error: unknown) => ({ error }),
            )
          : undefined;
      if (!pending) {
        await persistSnapshot?.();
      }
      const ready = pending
        ? async () => {
            const failed = await pending;
            if (failed) {
              throw failed.error;
            }
            await beforeCommit?.();
          }
        : beforeCommit;
      let location: string;
      try {
        location = await this.store.commit(
          this.metadataLocation,
          version,
          contents,
          codec,
          state,
          metadataCleanupEnabled(state) ? this[metadataState] : undefined,
          ready,
        );
      } catch (error) {
        // Wait for sibling writes before the caller cleans up any files they
        // created.
        await pending;
        throw error;
      }
      return this.createLocalTable(
        metastoreDirectory(state.location, this.store.io !== undefined),
        version,
        state,
        location,
        undefined,
        this.store,
      );
    }
    // A directory codec change competes with appends using the prior codec.
    const directoryCodec = metadataCodec(this[metadataState].properties);
    const { location, identity } = await commitMetadata(
      join(this.directory, 'metadata'),
      version,
      contents,
      directoryCodec,
      state,
      {
        base: this.metadataIdentity,
        imports: imports ?? control?.imports,
        signal: control?.signal,
        persistSnapshot,
        beforeCommit,
        syncFiles: this.syncFiles,
      },
    );
    return this.createLocalTable(
      this.directory,
      version,
      state,
      location,
      undefined,
      undefined,
      identity,
      this.syncFiles,
    );
  }

  protected nextMetadata(
    this: LocalTableInternal,
    base: TableMetadata,
    time = nextMetadataTimestamp(base['last-updated-ms']),
  ): TableMetadata {
    const metadata = { ...base, 'last-updated-ms': time };
    if (!this.stagedTransaction) {
      metadata['metadata-log'] = metadataHistory(base, this.metadataLocation);
    }
    return metadata;
  }

  protected retryMetadataCommit<T>(
    this: LocalTableInternal,
    prepare: (table: LocalTableInternal) => T | Promise<T>,
    commit: (
      table: LocalTableInternal,
      prepared: T,
    ) => Promise<LocalTableInternal>,
    control?: WriteControl,
    waitForRetry?: WaitForCommitRetry,
  ): Promise<LocalTableInternal> {
    const policy = this.stagedTransaction
      ? noCommitRetry
      : (waitForRetry ??
        metadataCommitRetryPolicy(this[metadataState], control?.signal));
    return retryCommitConflicts<LocalTableInternal, T>(
      this,
      policy,
      async (table) => {
        control?.signal?.throwIfAborted();
        return prepare(table.localTableHandle());
      },
      (table, prepared) => {
        control?.signal?.throwIfAborted();
        return commit(table, prepared);
      },
      control,
    );
  }

  protected updateMetadata(
    this: LocalTableInternal,
    plan: (
      base: TableMetadata,
    ) => TableMetadata | undefined | Promise<TableMetadata | undefined>,
    control?: WriteControl,
  ): Promise<LocalTableInternal> {
    return this.retryMetadataCommit(
      (table) => plan(table[metadataState]),
      (table, prepared) =>
        prepared
          ? table.save(table.nextMetadata(prepared), undefined, control)
          : Promise.resolve(table),
      control,
    );
  }
}
