import { LocalImports } from './local/imports.js';
import { assertSnapshotRefsWritable } from '../metadata/snapshot/index.js';
import { mainBranch } from '../metadata/schema/values.js';
import {
  commitRetryPolicy,
  noCommitRetry,
} from '../commit/retry.js';
import type { DataFiles } from '../write/append/index.js';
import type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
} from '../write/delete/index.js';
import type { EqualityDeleteOptions } from '../write/delete/equality.js';
import type { MergeOptions } from '../write/merge/index.js';
import type { ColumnReference } from '../metadata/schema/fields.js';
import { metadataState } from './iceberg-table.js';
import { isLocalFileIO } from '../io/local/file-io.js';
import type { TableMetadata } from '../metadata/index.js';
import type {
  FileDelta,
  RewriteFilesOptions,
  RowDeltaOptions,
} from '../write/file-delta/index.js';
import type { OverwriteFilesOptions } from '../write/overwrite-files.js';
import type { Predicate } from '../predicate/index.js';
import { clonePredicate } from '../predicate/clone.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import type { RowUpdate, UpdateOptions } from '../write/update.js';
import { snapshotDeleteOptions, snapshotMergeOptions, snapshotUpdate }
  from '../write/rows/change-input.js';
import { WriteControl } from '../write/control.js';
import type { PreparedChange, Rows } from '../write/index.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableInternal } from './local-table-internal.js';
import { LocalTableStorage } from './storage.js';
import { cleanupFailedCommit } from './setup.js';
import {
  assertExpectedSnapshot,
  type ExpectedSnapshotOptions,
} from '../write/expected-snapshot.js';

export abstract class LocalTableRowChanges extends LocalTableStorage {
  async overwriteFiles(
    where: Predicate,
    files: DataFiles,
    options: OverwriteFilesOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const filter = clonePredicate(where);
    const { prepareFileOverwrite } =
      await import('../write/overwrite-files.js');
    return self.applyRowChange(
      settings,
      (io, base, _root, imports) =>
        prepareFileOverwrite(io, base, filter, files, settings, imports),
      'rebase',
    );
  }

  async deleteWhere(
    where: Predicate,
    options: PredicateDeleteOptions = {},
  ): Promise<LocalTable> {
    return (await this.deleteWhereWithCount(where, options)).table;
  }

  /** Return the visible rows matched by the successful delete plan. */
  async deleteWhereWithCount(
    where: Predicate,
    options: PredicateDeleteOptions = {},
  ): Promise<{ table: LocalTable; rowsAffected: bigint }> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const filter = clonePredicate(where);
    const { preparePredicateDelete } = await import('../write/delete/index.js');
    let rowsAffected = 0n;
    const table = await self.applyRowChange(
      settings,
      (io, base, root) => {
        // A retry can match zero rows.
        rowsAffected = 0n;
        return preparePredicateDelete(
          io, base, root, filter, settings, (count) => {rowsAffected = count;},
        );
      },
      settings.conflict === 'delete-latest' ? 'replan' : 'rebase',
    );
    return { table, rowsAffected };
  }

  async updateWhere(
    where: Predicate,
    update: RowUpdate,
    options: UpdateOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { filter, change } = snapshotUpdate(where, update);
    const { prepareUpdate } = await import('../write/update.js');
    return self.applyRowChange(
      settings,
      (io, base, root) =>
        prepareUpdate(io, base, root, filter, change, settings),
      settings.retries ?? 'rebase',
    );
  }

  async mergeInto(rows: Rows, options: MergeOptions = {}): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = snapshotMergeOptions(options);
    const { prepareMerge } = await import('../write/merge/index.js');
    return self.applyRowChange(
      settings,
      (io, base, root) => prepareMerge(io, base, root, rows, settings),
      'rebase',
    );
  }

  async deletePositions(
    input: Iterable<PositionDelete, unknown, unknown>,
    options: PositionDeleteOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = snapshotDeleteOptions(options);
    const { prepareExplicitPositionDeletes } =
      await import('../write/delete/index.js');
    return self.applyRowChange(
      settings,
      (io, base, root) => prepareExplicitPositionDeletes(
        io,
        base,
        root,
        input,
        settings,
        isLocalFileIO(io) && !self.store,
      ),
      'rebase',
    );
  }

  async applyRowChange(
    this: LocalTableInternal,
    options: DeleteOptions & ExpectedSnapshotOptions,
    prepare: (
      io: WritableFileIO,
      base: TableMetadata,
      root: string,
      imports?: LocalImports,
    ) => Promise<PreparedChange | undefined>,
    retry?: number | 'rebase' | 'replan',
    rebasePreparedChange = false,
  ): Promise<LocalTableInternal> {
    const control = new WriteControl(options);
    if (!this.store) {
      control.imports = new LocalImports();
    }
    control.signal?.throwIfAborted();
    const initial = await this.writeBase(control.signal);
    const branch = options.branch ?? mainBranch;
    assertExpectedSnapshot(
      initial, branch, options.expectedSnapshotId, 'Row change',
    );
    if (options.branch !== undefined && options.branch !== mainBranch) {
      assertSnapshotRefsWritable(initial);
    }
    const rebase = retry === 'rebase' || rebasePreparedChange;
    const retries = typeof retry === 'number' ? retry : options.retries;
    const waitForRetry =
      (retry === undefined &&
        initial.properties?.['commit.retry.num-retries'] === undefined) ||
      (this.stagedTransaction && typeof retry !== 'number')
        ? noCommitRetry
        : commitRetryPolicy(initial, {
            ...(retries !== undefined && { retries }),
            signal: control.signal,
          });
    const io = control.fileIO(this.io);
    const { validateRowChangeRetry } =
      await import('../write/rows/plan.js');
    let retained: PreparedChange | undefined;
    try {
      return await this.retryWriteCommit(
        waitForRetry,
        async (table, attempt) => {
          const active = table[metadataState];
          assertExpectedSnapshot(
            active, branch, options.expectedSnapshotId, 'Row change',
          );
          if (attempt) {
            if (retained) {
              const { rebaseRowChange } =
                await import('../write/rows/change-rebase.js');
              return rebaseRowChange(io, initial, active, retained, options);
            }
            validateRowChangeRetry(initial, active);
          }
          const planned = await prepare(
            io, active, table.writeLocation(active), control.imports,
          );
          if (rebase) {
            retained = planned;
          }
          if (!planned) {
            control.signal?.throwIfAborted();
          }
          return planned;
        },
        async (table, planned) => {
          if (!planned) {
            return table;
          }
          try {
            return await table.commitContent(planned, {
              branch: options.branch ?? mainBranch,
              encryption: options.encryption,
              control,
              waitForFinalWrite: planned.waitForFinalWrite,
            });
          } catch (error) {
            if (!rebase) {
              await planned.waitForFinalWrite?.().catch(() => {});
              await cleanupFailedCommit(
                table.io, planned.created, error, control,
              );
            }
            throw error;
          }
        },
        control,
        initial,
      );
    } catch (error) {
      if (retained) {
        await retained.waitForFinalWrite?.().catch(() => {});
        await cleanupFailedCommit(this.io, retained.created, error, control);
      }
      throw error;
    }
  }

  async deleteEqual(
    columns: readonly ColumnReference[],
    rows: Rows,
    options: EqualityDeleteOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = snapshotDeleteOptions(options);
    const keys = structuredClone(columns);
    const { prepareEqualityDelete } =
      await import('../write/delete/equality.js');
    return self.applyRowChange(
      settings,
      (io, base, root) =>
        prepareEqualityDelete(io, base, root, keys, rows, settings),
      'rebase',
    );
  }

  rowDelta(
    files: FileDelta,
    options: RowDeltaOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const delta = structuredClone(files);
    const settings = { ...options };
    return self.applyRowChange(
      settings,
      async (io, table, _root, imports) =>
        (await import('../write/file-delta/prepare.js')).prepareFileDelta(
          io,
          table,
          delta,
          settings,
          false,
          imports,
        ),
      settings.retries,
    );
  }

  rewriteFiles(
    files: FileDelta,
    options: RewriteFilesOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const delta = structuredClone(files);
    const settings = { ...options };
    return self.applyRowChange(
      settings,
      async (io, table, _root, imports) =>
        (await import('../write/file-delta/prepare.js')).prepareFileDelta(
          io,
          table,
          delta,
          settings,
          true,
          imports,
        ),
      settings.retries,
    );
  }

  async removeFiles(
    paths: Iterable<string, unknown, unknown>,
    options: DeleteOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { prepareRemoveFiles } = await import('../write/delete/index.js');
    return self.applyRowChange(
      settings,
      (io, base) => prepareRemoveFiles(io, base, new Set(paths), settings),
      'rebase',
    );
  }

  async removeDanglingDeletes(
    options: DeleteOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { prepareRemoveDanglingDeletes } =
      await import('../maintenance/deletes/dangling.js');
    return self.applyRowChange(
      settings,
      (io, base) => prepareRemoveDanglingDeletes(io, base, settings),
      'replan',
    );
  }
}
