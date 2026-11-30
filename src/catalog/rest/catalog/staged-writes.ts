import { mainBranch } from '../../../metadata/values.js';
import { IcebergError } from '../../../errors.js';
import type { TableIdentifier } from '../../types.js';
import type {
  AppendFilesOptions,
  DataFiles,
  ManifestPaths,
} from '../../../write/append/index.js';
import { commitRetryPolicy, noCommitRetry } from '../../../commit/retry.js';
import type { DeleteOptions } from '../../../write/delete/index.js';
import type { Snapshot, TableMetadata } from '../../../metadata/index.js';
import type { SnapshotChanges } from '../transaction/stage-snapshot.js';
import { RestCommitUnknownError } from '../errors.js';
import { assertClientPlanning } from '../scan/planning-mode.js';
import type { RestTableResponse } from '../types.js';
import type { RowWriteOperation } from '../../../write/row-write-plan.js';
import type { WritableFileIO } from '../../../io/file-io.js';
import { cleanupFiles } from '../../../io/file-io.js';
import { WriteControl } from '../../../write/control.js';
import type {
  AppendOptions,
  PreparedChange,
  ReplacePartitionsOptions,
  Rows,
} from '../../../write/index.js';
import { CatalogSnapshots } from './snapshots.js';
import { snapshotWriteAttempt, writableRestStorage } from './publication.js';

export abstract class CatalogStagedWrites extends CatalogSnapshots {
  async append(
    id: TableIdentifier,
    rows: Rows,
    options: AppendOptions = {},
  ): Promise<RestTableResponse> {
    return this.writeRows(id, rows, options, 'append');
  }

  async appendFiles(
    id: TableIdentifier,
    data: DataFiles,
    options: AppendFilesOptions = {},
  ): Promise<RestTableResponse> {
    const { collectDataFiles, prepareFileAppend } =
      await import('../../../write/append/file-import.js');
    return this.appendExternalFiles(
      id,
      options,
      (table, signal) => collectDataFiles(table, data, signal),
      prepareFileAppend,
    );
  }

  /**
   * Registers unassigned data manifests, copying files with a missing schema ID
   * header.
   */
  async appendManifests(
    id: TableIdentifier,
    data: ManifestPaths,
    options: AppendFilesOptions = {},
  ): Promise<RestTableResponse> {
    const { collectManifestPaths, prepareManifestAppend } =
      await import('../../../write/append/manifest-import.js');
    return this.appendExternalFiles(
      id,
      options,
      (_, signal) => collectManifestPaths(data, signal),
      prepareManifestAppend,
    );
  }

  private async appendExternalFiles<Input>(
    id: TableIdentifier,
    options: AppendFilesOptions,
    collect: (table: TableMetadata, signal?: AbortSignal) => Promise<Input[]>,
    prepare: (
      io: WritableFileIO,
      table: TableMetadata,
      parent: Snapshot | undefined,
      files: readonly Input[],
      options: AppendFilesOptions,
    ) => Promise<Omit<SnapshotChanges, 'removed'>>,
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const control = new WriteControl(settings);
    const table = await this.loadTableForWrite(id, { signal: control.signal });
    const uuid = table.metadata['table-uuid'];
    const files = await collect(table.metadata, control.signal);
    if (!files.length) {
      return table;
    }
    const waitForRetry = commitRetryPolicy(table.metadata, settings);
    const branch = settings.branch ?? mainBranch;
    const stageOnly = settings.stageOnly === true;
    return this.retrySnapshotPublication(
      id,
      table,
      waitForRetry,
      async (current) => {
        const base = current.metadata;
        if (base['table-uuid'] !== uuid) {
          throw new IcebergError(
            'COMMIT_BASE_REPLACED',
            'Table UUID changed during file append',
          );
        }
        const { parent, write } = snapshotWriteAttempt(
          current,
          branch,
          settings.encryption,
          this.metadataLocationGuard !== undefined,
        );
        const storage = writableRestStorage(
          await this.tables.fileIO(this.table(id), current),
          'REST file appends require writable file I/O',
        );
        const io = control.fileIO(storage);
        return {
          parent,
          io,
          write,
          planned: await prepare(io, base, parent, files, settings),
        };
      },
      (current, { parent, io, planned, write }) =>
        this.publishSnapshot(
          id,
          current,
          parent,
          branch,
          io,
          { ...planned, removed: [], stageOnly },
          write,
          control,
        ),
      control,
      (prepared) => stageOnly && !prepared.parent,
      { resolveSpecs: true },
    );
  }

  async replacePartitions(
    id: TableIdentifier,
    rows: Rows,
    options: ReplacePartitionsOptions = {},
  ): Promise<RestTableResponse> {
    return this.writeRows(id, rows, options, 'partition replacement');
  }

  protected async applyRowChange(
    id: TableIdentifier,
    options: DeleteOptions,
    prepare: (
      io: WritableFileIO,
      table: TableMetadata,
      tableLocation: string,
    ) => Promise<PreparedChange | undefined>,
    retry?: number | 'rebase' | 'replan',
    rebasePreparedChange = false,
  ): Promise<RestTableResponse> {
    const control = new WriteControl(options);
    const table = await this.loadTableForWrite(id, { signal: control.signal });
    const branch = options.branch ?? mainBranch;
    const initial = table.metadata;
    const rebase = retry === 'rebase' || rebasePreparedChange;
    const retries = typeof retry === 'number' ? retry : options.retries;
    const waitForRetry =
      retry === undefined &&
        initial.properties?.['commit.retry.num-retries'] === undefined
        ? noCommitRetry
        : commitRetryPolicy(initial, {
            ...(retries !== undefined && { retries }),
            signal: control.signal,
          });
    const path = this.table(id);
    const { validateRowChangeRetry } =
      await import('../../../write/row-write-plan.js');
    let retained: { io: WritableFileIO; plan: PreparedChange } | undefined;
    try {
      return await this.retrySnapshotPublication(
        id,
        table,
        waitForRetry,
        async (current, attempt) => {
          if (attempt && !retained) {
            validateRowChangeRetry(initial, current.metadata);
          }
          assertClientPlanning(current);
          const { parent, write } = snapshotWriteAttempt(
            current,
            branch,
            options.encryption,
            this.metadataLocationGuard !== undefined,
          );
          const storage = writableRestStorage(
            await this.tables.fileIO(path, current),
            'REST row changes require writable file I/O',
          );
          const io = control.fileIO(storage);
          control.signal?.throwIfAborted();
          const base = current.metadata;
          let planned: PreparedChange | undefined;
          if (retained) {
            const { rebaseRowChange } =
              await import('../../../write/row-change-rebase.js');
            planned = await rebaseRowChange(
              io, initial, base, retained.plan, options,
            );
          } else {
            planned = await prepare(io, base, base.location);
          }
          if (rebase && planned && !retained) {
            retained = { io, plan: planned };
          }
          if (!planned) {
            control.signal?.throwIfAborted();
          }
          return planned && { io, parent, planned, write };
        },
        async (current, prepared) => {
          if (!prepared) {
            return current;
          }
          const { io, parent, planned, write } = prepared;
          try {
            return await this.publishSnapshot(
              id,
              current,
              parent,
              branch,
              io,
              planned,
              write,
              control,
            );
          } catch (error) {
            if (
              !rebase && (!(error instanceof RestCommitUnknownError) ||
                control.failedBeforeCommit(error))
            ) {
              await cleanupFiles(io, planned.created);
            }
            throw error;
          }
        },
        control,
        undefined,
        { allSnapshots: rebase, resolveSpecs: true },
      );
    } catch (error) {
      if (
        retained &&
        (!(error instanceof RestCommitUnknownError) ||
          control.failedBeforeCommit(error))
      ) {
        await cleanupFiles(retained.io, retained.plan.created);
      }
      throw error;
    }
  }

  private async writeRows(
    id: TableIdentifier,
    rows: Rows,
    options: ReplacePartitionsOptions,
    operation: RowWriteOperation,
  ): Promise<RestTableResponse> {
    options = { ...options };
    const control = new WriteControl(options);
    const table = await this.loadTableForWrite(id, { signal: control.signal });
    const branch = options.branch ?? mainBranch;
    const kms = options.encryption;
    const initialAttempt = snapshotWriteAttempt(
      table,
      branch,
      kms,
      this.metadataLocationGuard !== undefined,
    );
    const initial = table.metadata;
    const uuid = initial['table-uuid'];
    if (!uuid) {
      throw new IcebergError(
        'INVALID_METADATA',
        `REST ${operation} requires a table UUID`,
      );
    }
    const waitForRetry = commitRetryPolicy(initial, options);
    const stageOnly = options.stageOnly === true;
    const { stagedWriteSummary, writeDataFiles } =
      await import('../../../write/index.js');
    const staging = stagedWriteSummary(options);
    const tablePath = this.table(id);
    const storageError = `REST ${operation} requires writable file I/O`;
    const initialIO = writableRestStorage(
      await this.tables.fileIO(tablePath, table), storageError,
    );
    const prepared = await writeDataFiles(
      control.fileIO(initialIO),
      initial,
      initial.location,
      rows,
      options,
    );
    if (!prepared.files.length) {
      return table;
    }

    try {
      const { RowWritePlan } = await import('../../../write/row-write-plan.js');
      const { loadSnapshotManifests } =
        await import('../../../manifests/snapshot-manifests.js');
      const plan = new RowWritePlan(
        prepared,
        operation,
        staging,
        options.conflict,
        options.transformResolver,
      );
      return await this.retrySnapshotPublication(
        id,
        table,
        waitForRetry,
        async (current, attempt) => {
          const base = current.metadata;
          if (base['table-uuid'] !== uuid) {
            throw new IcebergError(
              'COMMIT_BASE_REPLACED',
              `Table UUID changed during ${operation}`,
            );
          }
          plan.validateMetadata(initial, base);
          const { parent, write } =
            attempt === 0
              ? initialAttempt
              : snapshotWriteAttempt(
                  current,
                  branch,
                  kms,
                  this.metadataLocationGuard !== undefined,
                );
          const storage =
            attempt === 0
              ? initialIO
              : writableRestStorage(
                  await this.tables.fileIO(tablePath, current), storageError,
                );
          const io = control.fileIO(storage);
          const prior = parent
            ? await loadSnapshotManifests(io, parent, base, kms)
            : [];
          return {
            io,
            parent,
            write,
            content: await plan.prepareContent(io, base, prior),
          };
        },
        (current, { io, parent, content, write }) =>
          this.publishSnapshot(
            id,
            current,
            parent,
            branch,
            io,
            { ...content, stageOnly },
            write,
            control,
          ),
        control,
        (prepared) => stageOnly && !prepared.parent,
        { resolveSpecs: true },
      );
    } catch (error) {
      // A catalog or network failure can occur after the snapshot has been
      // committed.
      if (
        !(error instanceof RestCommitUnknownError) ||
        control.failedBeforeCommit(error)
      ) {
        await cleanupFiles(initialIO, prepared.files.map((file) => file.path));
      }
      throw error;
    }
  }
}
