import { LocalImports } from './local/imports.js';
import { mainBranch } from '../metadata/schema/values.js';
import type {
  AppendFilesOptions,
  DataFiles,
  ManifestPaths,
} from '../write/append/index.js';
import { commitRetryPolicy } from '../commit/retry.js';
import { encryptionWriter as assertWritableMetadata }
  from '../encryption/writer-options.js';
import { metadataState } from './iceberg-table.js';
import { isLocalFileIO } from '../io/local/file-io.js';
import { assertSnapshotRefsWritable, writeBranchSnapshot }
  from '../metadata/snapshot/index.js';
import type { RowWriteOperation } from '../write/rows/plan.js';
import type { SnapshotContent } from '../write/snapshot/prepare.js';
import { WriteControl } from '../write/control.js';
import type {
  AppendOptions,
  ReplacePartitionsOptions,
  Rows,
} from '../write/index.js';
import type { LocalTable } from './local-table.js';
import type { LocalTableInternal } from './local-table-internal.js';
import type { Snapshot, TableMetadata } from '../metadata/index.js';
import { LocalTableStorage } from './storage.js';
import { cleanupFailedCommit } from './setup.js';
import type { LocalSnapshotPublication } from './setup.js';
import { snapshotSchemaGuard } from '../write/rows/schema-guard.js';
import { assertExpectedSnapshot } from '../write/expected-snapshot.js';
import { measureWriteTiming } from '../write/timing.js';

function recordSnapshot(
  metadata: TableMetadata,
  base: TableMetadata,
  snapshot: Snapshot,
  nextRowId: bigint | undefined,
  branch: string,
  stageOnly: boolean | undefined,
): void {
  const {
    'snapshot-id': snapshotId,
    'timestamp-ms': time,
    'sequence-number': sequence,
  } = snapshot;
  if (sequence !== undefined) {
    metadata['last-sequence-number'] = sequence;
  }
  if (!stageOnly && (base['format-version'] >= 2 || base.refs)) {
    metadata.refs = {
      ...metadata.refs,
      [branch]: {
        ...metadata.refs?.[branch],
        type: 'branch',
        'snapshot-id': snapshotId,
      },
    };
  }
  if (nextRowId !== undefined) {
    metadata['next-row-id'] = nextRowId;
  }
  metadata.snapshots = [...(metadata.snapshots ?? []), snapshot];
  if (branch === mainBranch && !stageOnly) {
    metadata['current-snapshot-id'] = snapshotId;
    metadata['snapshot-log'] = [
      ...(metadata['snapshot-log'] ?? []),
      { 'snapshot-id': snapshotId, 'timestamp-ms': time },
    ];
  }
}

export abstract class LocalTableWrites extends LocalTableStorage {
  async append(rows: Rows, options: AppendOptions = {}): Promise<LocalTable> {
    const self = this.localTableHandle();
    return self.writeRows(rows, options, 'append');
  }

  async appendFiles(
    data: DataFiles,
    options: AppendFilesOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const control = new WriteControl(settings);
    if (!self.store) {
      control.imports = new LocalImports();
    }
    const io = control.fileIO(self.io);
    const starting = await self.writeBase(control.signal);
    const branch = settings.branch ?? mainBranch;
    assertExpectedSnapshot(
      starting, branch, settings.expectedSnapshotId, 'File append',
    );
    const { collectDataFiles, prepareFileAppend } =
      await import('../write/append/file-import.js');
    const files = await collectDataFiles(starting, data, settings.signal);
    if (!files.length) {
      return self;
    }
    const waitForRetry = commitRetryPolicy(starting, settings);
    return self.retryWriteCommit(
      waitForRetry,
      (table) => {
        const base = table[metadataState];
        assertExpectedSnapshot(
          base, branch, settings.expectedSnapshotId, 'File append',
        );
        return prepareFileAppend(
          io,
          base,
          writeBranchSnapshot(base, branch),
          files,
          settings,
          { imports: control.imports },
        );
      },
      (table, content) =>
        table.commitContent(
          { ...content, removed: [] },
          {
            branch,
            encryption: settings.encryption,
            stageOnly: settings.stageOnly === true,
            control,
          },
        ),
      control,
      starting,
    );
  }

  /**
   * Registers unassigned data manifests and assigns snapshot IDs to v1 entries.
   */
  async appendManifests(
    data: ManifestPaths,
    options: AppendFilesOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    const settings = { ...options };
    const control = new WriteControl(settings);
    if (!self.store) {
      control.imports = new LocalImports();
    }
    const io = control.fileIO(self.io);
    const starting = await self.writeBase(control.signal);
    const branch = settings.branch ?? mainBranch;
    assertExpectedSnapshot(
      starting, branch, settings.expectedSnapshotId, 'Manifest append',
    );
    const { collectManifestPaths, prepareManifestAppend } =
      await import('../write/append/manifest-import.js');
    const paths = await collectManifestPaths(data, control.signal);
    if (!paths.length) {
      return self;
    }
    const waitForRetry = commitRetryPolicy(starting, settings);
    return self.retryWriteCommit(
      waitForRetry,
      (table) => {
        const base = table[metadataState];
        assertExpectedSnapshot(
          base, branch, settings.expectedSnapshotId, 'Manifest append',
        );
        return prepareManifestAppend(
          io,
          base,
          writeBranchSnapshot(base, branch),
          paths,
          settings,
          control.imports,
        );
      },
      (table, content) =>
        table.commitContent(
          { ...content, removed: [] },
          {
            branch,
            encryption: settings.encryption,
            stageOnly: settings.stageOnly === true,
            control,
          },
        ),
      control,
      starting,
    );
  }

  async replacePartitions(
    rows: Rows,
    options: ReplacePartitionsOptions = {},
  ): Promise<LocalTable> {
    const self = this.localTableHandle();
    return self.writeRows(rows, options, 'partition replacement');
  }

  async writeRows(
    this: LocalTableInternal,
    rows: Rows,
    options: ReplacePartitionsOptions,
    operation: RowWriteOperation,
  ): Promise<LocalTableInternal> {
    options = snapshotSchemaGuard(options);
    const control = new WriteControl(options);
    const io = control.fileIO(this.io);
    const base = await this.writeBase(control.signal);
    const waitForRetry = commitRetryPolicy(base, options);
    const stageOnly = options.stageOnly === true;
    const { stagedWriteSummary, writeDataFiles } =
      await import('../write/index.js');
    const staging = stagedWriteSummary(options);
    const branch = options.branch ?? mainBranch;
    assertExpectedSnapshot(
      base, branch, options.expectedSnapshotId, operation,
    );
    if (branch !== mainBranch) {
      assertSnapshotRefsWritable(base);
    }
    const overwrite = operation === 'partition replacement';
    let overlapLocalWrites: 'files' | 'commit' | undefined;
    if (isLocalFileIO(io)) {
      if (overwrite) {
        overlapLocalWrites = 'files';
      } else {
        overlapLocalWrites = 'commit';
      }
    } else {
      overlapLocalWrites = undefined;
    }
    const prepared = await writeDataFiles(
      io,
      base,
      this.writeLocation(base),
      rows,
      options,
      { overlapLocalWrites },
    );
    if (!prepared.files.length &&
      !(overwrite ? options.overwriteByRowFilter : options.commitEmpty)) {
      return this;
    }
    try {
      const { RowWritePlan } = await import('../write/rows/plan.js');
      const { loadSnapshotManifests } =
        await import('../manifests/snapshot-manifests.js');
      const plan = new RowWritePlan(
        prepared,
        operation,
        staging,
        options,
      );
      return await this.retryWriteCommit(
        waitForRetry,
        async (table) => {
          const active = table[metadataState];
          assertExpectedSnapshot(
            active, branch, options.expectedSnapshotId, operation,
          );
          plan.validateMetadata(base, active);
          const parent = overwrite
            ? writeBranchSnapshot(active, branch)
            : undefined;
          let prior: import('../manifests/index.js').ManifestFile[] | undefined;
          if (parent) {
            prior = await loadSnapshotManifests(
              io,
              parent,
              active,
              options.encryption,
            );
          } else if (overwrite) {
            prior = [];
          } else {
            prior = undefined;
          }
          return plan.prepareContent(io, active, prior);
        },
        (table, content) => content
          ? table.commitContent(content, {
              branch,
              encryption: options.encryption,
              stageOnly,
              control,
              waitForFinalWrite: prepared.waitForFinalWrite,
            })
          : Promise.resolve(table),
        control,
        base,
      );
    } catch (error) {
      let files = prepared.files;
      await prepared.waitForFinalWrite?.().catch(() => {
        // The last file belongs to this append only if its exclusive write
        // succeeded.
        files = files.slice(0, -1);
      });
      await cleanupFailedCommit(
        this.io,
        files.map((file) => file.path),
        error,
        control,
      );
      throw error;
    }
  }

  async commitContent(
    this: LocalTableInternal,
    content: SnapshotContent,
    {
      branch,
      encryption: kms,
      stageOnly,
      control,
      waitForFinalWrite,
    }: LocalSnapshotPublication,
  ): Promise<LocalTableInternal> {
    control?.signal?.throwIfAborted();
    const io = control?.fileIO(this.io) ?? this.io;
    const base = this[metadataState];
    const encryption = assertWritableMetadata(base, kms);
    const parent = writeBranchSnapshot(base, branch);
    const { assignSnapshotKey, persistSnapshotFiles, prepareSnapshotCommit } =
      await import('../write/snapshot/prepare.js');
    const prepare = () => measureWriteTiming(
      control?.onTiming, 'manifest-prepare', () => prepareSnapshotCommit({
        io,
        table: base,
        root: this.metadataArtifactLocation(base),
        parent,
        encryption,
        content,
        files: this.stagedTransaction?.files,
        engine: control?.snapshotEngine,
        snapshotSummary: control?.snapshotSummary,
        transformResolver: control?.transformResolver,
      }),
    );
    const prepared = await (control ? control.preparing(prepare) : prepare());
    const { snapshot, nextRowId, keyMetadata } = prepared;
    const snapshotId = snapshot['snapshot-id'];
    const metadata = this.nextMetadata(base, snapshot['timestamp-ms']);
    recordSnapshot(metadata, base, snapshot, nextRowId, branch, stageOnly);
    const assignKeys = () =>
      assignSnapshotKey(metadata, snapshot, keyMetadata, encryption);
    const keys = await (control ? control.preparing(assignKeys) : assignKeys());
    if (keys) {
      metadata['encryption-keys'] = [
        ...(metadata['encryption-keys'] ?? []),
        ...keys.added,
      ];
    }
    const persisted: string[] = [];
    // Leave a worker available to sync the metadata file while the snapshot
    // files are written.
    const persistSnapshot = () => measureWriteTiming(
      control?.onTiming, 'manifest-write', () => persistSnapshotFiles(
        io, prepared, persisted, {
          files: this.stagedTransaction?.files,
          prerequisite: waitForFinalWrite,
          concurrency: 3,
        },
      ),
    );
    try {
      const persist = control
        ? () => control.preparing(persistSnapshot)
        : persistSnapshot;
      const checkEnforced =
        content.constraintStatuses === undefined &&
        base.constraints?.some((constraint) => constraint.enforced);
      if (checkEnforced || content.verifyRewriteRows) {
        await persist();
      }
      if (content.verifyRewriteRows) {
        const { validateRewriteRows } =
          await import('../write/file-delta/lineage.js');
        const validate = () => validateRewriteRows(
          io, base, metadata, parent, snapshot, content,
          kms, control?.signal, control?.orc,
        );
        await (control ? control.preparing(validate) : validate());
      }
      if (checkEnforced) {
        const { validateLocalConstraints } =
          await import('../write/constraint-validation.js');
        const validate = () =>
          validateLocalConstraints(
            io,
            metadata,
            snapshot,
            parent,
            content,
            kms,
            control?.signal,
            control?.constraintFunctions,
            control?.orc,
          );
        snapshot['constraint-statuses'] = await (control
          ? control.preparing(validate)
          : validate());
      }
      const save = () => this.save(
        metadata,
        checkEnforced || content.verifyRewriteRows ? undefined : persist,
        control,
      );
      const table = await (this.stagedTransaction
        ? save()
        : measureWriteTiming(control?.onTiming, 'commit', save));
      const manifestList = prepared.staged.at(-1);
      if (manifestList) {
        table.rememberCommittedManifestList(
          snapshotId,
          prepared.manifests,
          manifestList.bytes.byteLength,
        );
      }
      return table;
    } catch (error) {
      await cleanupFailedCommit(this.io, persisted, error, control);
      throw error;
    }
  }
}
