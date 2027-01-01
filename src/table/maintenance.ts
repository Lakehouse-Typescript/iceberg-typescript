import { snapshotSchemaGuard } from '../write/guards.js';
import { join } from 'node:path';
import { coordinateLocalFiles } from './local/coordination.js';
import { requiredValue } from '../required-value.js';
import { writeBranchSnapshot } from '../metadata/snapshot/index.js';
import { usesV4RootManifests } from '../metadata/partitioning/layout.js';
import { resolveMetadataPath } from '../metadata/location.js';
import { mainBranch } from '../metadata/schema/values.js';
import { snapshotCleanupLevel } from
  '../maintenance/expiration/cleanup-level.js';
import { IcebergError } from '../errors.js';
import { commitRetryPolicy } from '../commit/retry.js';
import type {
  CompactOptions,
  CompactionBatch,
} from '../maintenance/compaction/index.js';
import type {
  RewritePositionDeleteFilesOptions,
} from '../maintenance/deletes/position-rewrite.js';
import type { ConvertEqualityDeletesOptions }
  from '../maintenance/deletes/equality-conversion.js';
import type {
  FileMetricsRepairReport, FileMetricsRepairResult, RepairFileMetricsOptions,
} from '../maintenance/files/repair-metrics.js';
import { encryptionWriter as assertWritableMetadata }
  from '../encryption/writer-options.js';
import type { SnapshotFileCleanup } from '../maintenance/expiration/files.js';
import type {
  LocalSnapshotExpirationOptions,
} from '../maintenance/expiration/index.js';
import { removeExpiredSnapshots } from '../maintenance/expiration/plan.js';
import { metadataState } from './iceberg-table.js';
import { isLocalFileIO } from '../io/local/file-io.js';
import { CommitConflictError } from './local/metadata.js';
import { isMissingFile } from '../io/local/path.js';
import {
  assertSnapshotCleanupEnabled, planLocalSnapshotCleanup,
} from './local/snapshot-cleanup.js';
import type {
  OrphanFileCleanupOptions,
  OrphanFileCleanupResult,
} from '../maintenance/files/orphans.js';
import type {
  RewriteManifestsOptions,
} from '../maintenance/manifests/rewrite.js';
import { WriteControl } from '../write/control.js';
import type { DeleteOptions } from '../write/delete/types.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableInternal } from './local-table-internal.js';
import { assertLocalTableInternal } from './local-table-internal.js';
import { LocalTableStorage } from './storage.js';
import { cleanupLocalExpiredFiles } from './setup.js';

export abstract class LocalTableMaintenance extends LocalTableStorage {
  async metadataFileStats() {
    const { inspectMetadataFiles } = await import('./local/metadata-files.js');
    return inspectMetadataFiles(join(this.directory, 'metadata'));
  }

  async compact(options: CompactOptions = {}): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = snapshotSchemaGuard(options);
    const { commitPartialCompaction, planCompaction, prepareCompaction } =
      await import('../maintenance/compaction/index.js');
    const apply = (
      table: LocalTableInternal,
      settings: CompactOptions,
      batch?: CompactionBatch,
    ) =>
      table.applyRowChange(
        settings,
        (io, base, root) =>
          prepareCompaction(
            io,
            base,
            root,
            settings,
            isLocalFileIO(io) && !table.store,
            batch,
          ),
        settings.retries ?? (
          settings.expectedSnapshotId === undefined &&
          settings.partialProgress === undefined ? 'rebase' : undefined
        ),
        settings.expectedSnapshotId === undefined &&
          settings.partialProgress === undefined,
      );
    if (settings.partialProgress === undefined) {
      return apply(self, settings);
    }
    if (self.stagedTransaction) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Partial compaction requires a committed table outside a transaction',
      );
    }
    return (
      (await commitPartialCompaction<LocalTableInternal>(
        settings,
        async () => planCompaction(
          self.io, await self.writeBase(settings.signal), settings,
        ),
        (options, batch, table) => apply(table ?? self, options, batch),
      )) ?? self
    );
  }

  async rewritePositionDeleteFiles(
    options: RewritePositionDeleteFilesOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { preparePositionDeleteRewrite } =
      await import('../maintenance/deletes/position-rewrite.js');
    return self.applyRowChange(
      settings,
      (io, base, root) =>
        preparePositionDeleteRewrite(io, base, root, settings),
      settings.retries,
    );
  }

  async convertEqualityDeletes(
    options: ConvertEqualityDeletesOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options, ...(options.paths && {
      paths: [...options.paths],
    }) };
    const { prepareEqualityDeleteConversion } =
      await import('../maintenance/deletes/equality-conversion.js');
    return self.applyRowChange(
      settings,
      (io, base, root) =>
        prepareEqualityDeleteConversion(io, base, root, settings),
      'replan',
    );
  }

  async repairFileMetrics(
    options: RepairFileMetricsOptions = {},
  ): Promise<FileMetricsRepairResult<LocalTable>> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const { fileMetricsRepairSnapshot, planFileMetricsRepair } =
      await import('../maintenance/files/repair-metrics.js');
    if (settings.dryRun !== false) {
      const base = self[metadataState];
      const { report } = await planFileMetricsRepair(
        self.io, base, fileMetricsRepairSnapshot(base, settings), settings,
      );
      return { ...report, table: self };
    }
    let report: FileMetricsRepairReport | undefined;
    const table = await self.applyRowChange(settings, async (io, base) => {
      const parent = fileMetricsRepairSnapshot(base, settings);
      assertWritableMetadata(base, settings.encryption);
      const plan = await planFileMetricsRepair(io, base, parent, settings);
      report = plan.report;
      return plan.change;
    }, 'replan');
    return { ...requiredValue(
      report,
      "repairFileMetrics report value",
    ), table };
  }

  async finalizeV4Upgrade(options: DeleteOptions = {}): Promise<LocalTable> {
    const self = this.localTableHandle();
    const control = new WriteControl(options);
    const branch = options.branch ?? mainBranch;
    const { readV4Root } = await import('../manifests/v4/read-tree.js');
    const { planManifestRewrite } =
      await import('../maintenance/manifests/rewrite.js');
    const { migrateInheritedVectors } =
      await import('../maintenance/deletes/inherited-vectors.js');
    const finalize = async (table: LocalTableInternal): Promise<void> => {
      let base = table[metadataState];
      if (!usesV4RootManifests(base)) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE', 'Finalization requires native Iceberg v4',
        );
      }
      const initialParent = writeBranchSnapshot(base, branch);
      if (!initialParent) {
        return;
      }
      let parent = initialParent;
      const io = control.fileIO(table.io);
      const publication = { branch, encryption: options.encryption, control };
      if (parent['root-manifest'] === undefined) {
        table = await table.commitContent(
          { groups: [], removed: [], summary: { operation: 'replace' } },
          publication,
        );
        base = table[metadataState];
        parent = writeBranchSnapshot(base, branch) ?? parent;
      }
      const legacyPaths = async (snapshot: typeof parent) => {
        const { files } = await readV4Root(
          io, base, snapshot, options.encryption,
        );
        return new Set(files.flatMap((file) =>
          file.manifestInfo?.formatVersion === 0
            ? [resolveMetadataPath(base.location, file.location)]
            : [],
        ));
      };
      if (!(await legacyPaths(parent)).size) {
        return;
      }
      const converted = await table.convertEqualityDeletes(options);
      assertLocalTableInternal(converted);
      table = converted;
      const rewritten = await table.rewritePositionDeleteFiles(options);
      assertLocalTableInternal(rewritten);
      table = rewritten;
      table = await table.applyRowChange(
        options,
        (io, metadata, root) =>
          migrateInheritedVectors(io, metadata, root, options),
      );
      base = table[metadataState];
      parent = writeBranchSnapshot(base, branch) ?? parent;
      const rewrite = await planManifestRewrite(
        io, base, parent, options, await legacyPaths(parent),
      );
      if (rewrite) {
        await table.commitContent(
          { groups: [], removed: [], summary: rewrite.summary, rewrite },
          publication,
        );
      }
    };
    if (self.stagedTransaction) {
      await finalize(self);
      return self.stagedTransaction.current;
    }
    return self.retryWriteCommit(
      commitRetryPolicy(self[metadataState], options),
      async (table) => table,
      async (table) => {
        const committed = await table.transaction(
          (draft) => {
            assertLocalTableInternal(draft.table);
            return finalize(draft.table);
          },
          options,
        );
        assertLocalTableInternal(committed);
        return committed;
      },
      control,
    );
  }

  async rewriteManifests(
    options: RewriteManifestsOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const control = new WriteControl(settings);
    const io = control.fileIO(self.io);
    const waitForRetry = commitRetryPolicy(self[metadataState], settings);
    const branch = settings.branch ?? mainBranch;
    const { planManifestRewrite } =
      await import('../maintenance/manifests/rewrite.js');
    return self.retryWriteCommit(
      waitForRetry,
      async (table) => {
        settings.signal?.throwIfAborted();
        const base = table[metadataState];
        assertWritableMetadata(base, settings.encryption);
        const parent = writeBranchSnapshot(base, branch);
        const rewrite = await planManifestRewrite(io, base, parent, settings);
        settings.signal?.throwIfAborted();
        return rewrite;
      },
      async (table, rewrite) =>
        rewrite
          ? table.commitContent(
              { groups: [], removed: [], summary: rewrite.summary, rewrite },
              { branch, encryption: settings.encryption, control },
            )
          : table,
      control,
    );
  }

  async removeOrphanFiles(
    options: OrphanFileCleanupOptions = {},
  ): Promise<OrphanFileCleanupResult> {
    const self = this.localTableHandle();
    if (self.stagedTransaction) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Orphan file cleanup requires a committed table',
      );
    }
    const settings = { ...options };
    settings.signal?.throwIfAborted();
    const table = await self.refresh();
    assertLocalTableInternal(table);
    const { removeOrphanFiles } =
      await import('../maintenance/files/orphans.js');
    return removeOrphanFiles(
      table.io,
      table[metadataState],
      table.metadataLocation,
      settings,
      async () => {
        if (
          (await table.refresh()).metadataLocation !== table.metadataLocation
        ) {
          throw new CommitConflictError(
            'Table metadata changed during orphan file cleanup',
          );
        }
      },
      table.store ? undefined : {
        directory: table.directory,
        runBatch: (work) => coordinateLocalFiles(
          join(table.directory, 'metadata'), 'cleanup', work,
        ),
      },
    );
  }

  async expireSnapshots(
    options: LocalSnapshotExpirationOptions = {},
  ): Promise<LocalTable> {
    return (await this.expireSnapshotsWithStats(options)).table;
  }

  async expireSnapshotsWithStats(options: LocalSnapshotExpirationOptions = {}) {
    let deletedFiles = 0;
    let expiredSnapshots = 0;
    const self = this.localTableHandle();
    const settings = { ...options, now: options.now ?? Date.now() };
    const control = settings.signal && new WriteControl(settings);
    const table = await self.retryMetadataCommit(
      (table) => table.prepareExpiration(settings),
      async (table, prepared) => {
        if (!prepared) {
          return table;
        }
        const { metadata, request, expiredFiles } = prepared;
        const published = await table.save(
          table.nextMetadata(metadata), undefined, control,
        );
        if (request) {
          table.stagedTransaction?.snapshotCleanups.push(request);
        }
        expiredSnapshots = prepared.expiredSnapshots;
        deletedFiles = await published[cleanupLocalExpiredFiles](expiredFiles);
        return published;
      },
      control,
      commitRetryPolicy(self[metadataState], settings),
    );
    return { table: table as LocalTable, deletedFiles, expiredSnapshots };
  }

  async prepareExpiration(
    this: LocalTableInternal,
    options: LocalSnapshotExpirationOptions,
  ) {
    const level = snapshotCleanupLevel(options.cleanupLevel);
    const base = this[metadataState];
    assertSnapshotCleanupEnabled(base, level);
    const { planSnapshotExpiration } =
      await import('../maintenance/expiration/index.js');
    const { snapshotIds, refNames } = planSnapshotExpiration(base, options);
    if (
      !snapshotIds.length &&
      !refNames.length &&
      !options.cleanExpiredMetadata
    ) {
      return;
    }
    const before = await this.writeBase(options.signal);
    const metadata = removeExpiredSnapshots(before, snapshotIds, refNames);
    const { cleanExpiredMetadata } =
      await import('../maintenance/expiration/index.js');
    const cleaned =
      options.cleanExpiredMetadata &&
      (await cleanExpiredMetadata(this.io, metadata, options.encryption));
    if (!snapshotIds.length && !refNames.length && !cleaned) {
      return;
    }
    const request =
      level !== 'none' && snapshotIds.length
        ? ({
            before,
            snapshotIds,
            level,
            encryption: options.encryption,
          } satisfies SnapshotFileCleanup)
        : undefined;
    const expiredFiles =
      request && !this.stagedTransaction
        ? await planLocalSnapshotCleanup(
            [request],
            metadata,
            this.metadataLocation,
            undefined,
            this.store?.io,
          )
        : [];
    return { metadata, request, expiredFiles, expiredSnapshots: snapshotIds.length };
  }

  async [cleanupLocalExpiredFiles](paths: string[]): Promise<number> {
    const self = this.localTableHandle();
    let deleted = 0;
    if (!paths.length) {
      return 0;
    }
    const { LocalSnapshotCleanupError } =
      await import('../maintenance/expiration/files.js');
    try {
      if ((await self.refresh()).metadataLocation !== self.metadataLocation) {
        throw new CommitConflictError(
          'Table metadata changed before snapshot file cleanup',
        );
      }
    } catch (error) {
      throw new LocalSnapshotCleanupError(self.metadataLocation, paths, [
        error,
      ]);
    }
    const errors: unknown[] = [];
    const pending: string[] = [];
    for (const path of paths) {
      try {
        await self.io.delete(path);
        deleted++;
      } catch (error) {
        if (isMissingFile(error)) {
          continue;
        }
        pending.push(path);
        errors.push(error);
      }
    }
    if (errors.length) {
      throw new LocalSnapshotCleanupError(
        self.metadataLocation,
        pending,
        errors,
      );
    }
    return deleted;
  }
}
