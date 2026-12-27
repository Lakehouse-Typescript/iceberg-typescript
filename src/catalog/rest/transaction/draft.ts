import { snapshotSchemaGuard } from '../../../write/guards.js';
import { assertNoReadRestrictions } from '../catalog/restriction-shape.js';
import { collectDataFiles, prepareFileAppend }
  from '../../../write/append/file-import.js';
import type {
  AppendFilesOptions, DataFiles, ManifestPaths,
} from '../../../write/append/index.js';
import { prepareCompaction, type CompactOptions }
  from '../../../maintenance/compaction/index.js';
import { prepareRemoveDanglingDeletes }
  from '../../../maintenance/deletes/dangling.js';
import {
  prepareExplicitPositionDeletes, preparePredicateDelete, prepareRemoveFiles,
} from '../../../write/delete/index.js';
import type {
  DeleteOptions, PositionDelete, PositionDeleteOptions, RowDeleteOptions,
} from '../../../write/delete/index.js';
import { prepareEqualityDelete, type EqualityDeleteOptions }
  from '../../../write/delete/equality.js';
import { catalogError } from '../../errors.js';
import type { ColumnReference } from '../../../metadata/schema/fields.js';
import { prepareFileDelta } from '../../../write/file-delta/prepare.js';
import type {
  FileDelta, RewriteFilesOptions, RowDeltaOptions,
} from '../../../write/file-delta/index.js';
import type { FileIO, WritableFileIO } from '../../../io/files/file-io.js';
import { IcebergTable } from '../../../table/iceberg-table.js';
import { asLong, stringifyIcebergJson } from '../../../metadata/index.js';
import type { CherryPickOptions } from '../../../table/cherry-pick/index.js';
import type {
  LongLike, PartitionFieldUpdate, Schema, SchemaInput, SortField,
  UpgradeFormatVersion,
} from '../../../metadata/index.js';
import { prepareMerge, type MergeOptions } from '../../../write/merge/index.js';
import { prepareFileOverwrite, type OverwriteFilesOptions }
  from '../../../write/overwrite-files.js';
import type { Predicate } from '../../../predicate/index.js';
import { clonePredicate } from '../../../predicate/clone.js';
import type { SchemaEdit } from '../../../schema-update/index.js';
import type { RestTableResponse } from '../types.js';
import type { SnapshotWriteOptions } from '../../../write/control.js';
import type { RewriteManifestsOptions }
  from '../../../maintenance/manifests/rewrite.js';
import {
  appendDraftManifests, finalizeRestV4Upgrade, rewriteDraftManifests,
} from './operations.js';
import {
  preparePositionDeleteRewrite, type RewritePositionDeleteFilesOptions,
} from '../../../maintenance/deletes/position-rewrite.js';
import {
  prepareEqualityDeleteConversion, type ConvertEqualityDeletesOptions,
} from '../../../maintenance/deletes/equality-conversion.js';
import type { RowWriteOperation } from '../../../write/rows/plan.js';
import { TransactionFiles } from '../../../commit/transaction-files.js';
import { prepareUpdate, type RowUpdate, type UpdateOptions }
  from '../../../write/update.js';
import type { AppendOptions, ReplacePartitionsOptions, Rows }
  from '../../../write/index.js';
import { RestDraftMetadata, replayTableOperations, verifyReplaySchema,
  type RestDraftOptions,
} from './metadata.js';
import { RestDraftLifecycle } from './draft-lifecycle.js';
import { RestDraftSchemaOperations } from './draft-schema-operations.js';
import { prepareRowWrite } from './row-write.js';
import {
  snapshotDeleteOptions, snapshotMergeOptions, snapshotRowWriteOptions,
  snapshotUpdate,
} from '../../../write/rows/change-input.js';
import type { RestTransaction } from './types.js';

import { replayDraftWrite, writeDraftSnapshot } from './draft-write.js';
import type { PrepareDraftWrite } from './draft-write.js';

export class RestTransactionDraft<
  Location extends string | undefined,
> implements RestTransaction<Location> {
  private open = true;
  private writing = false;
  private readonly files: TransactionFiles | undefined;
  private readonly io: FileIO | undefined;
  private readonly metadata: RestDraftMetadata;
  private readonly lifecycle: RestDraftLifecycle;
  private readonly schemaOperations: RestDraftSchemaOperations<Location>;
  private readonly uuid: string;
  private readonly operations: ((draft: RestTransactionDraft<Location>) =>
    void | Promise<void>)[] = [];

  constructor(
    private readonly base: RestTableResponse,
    private readonly location: Location,
    io?: FileIO,
    writer?: WritableFileIO,
    private readonly options: RestDraftOptions = {},
    private readonly recordOperations = false,
    previous?: RestTransactionDraft<Location>,
  ) {
    if (io) {
      assertNoReadRestrictions(base);
    }
    const uuid = base.metadata['table-uuid'];
    if (!uuid) {
      throw catalogError(
        'INVALID_METADATA',
        'REST transactions require a table UUID',
      );
    }
    this.uuid = uuid;
    this.files = writer
      ? previous?.files?.fork(writer) ?? new TransactionFiles(writer)
      : undefined;
    this.io = this.files?.io ?? io;
    this.metadata = new RestDraftMetadata(base.metadata, uuid, options.mode);
    this.lifecycle = new RestDraftLifecycle(
      this.base,
      this.metadata,
      this.uuid,
      this.options,
      this.files,
      () => this.assertReady(),
      () => this.close(),
    );
    this.schemaOperations = new RestDraftSchemaOperations(
      this.metadata,
      () => this.assertReady(),
      (operation) => {
        this.operations.push(operation);
      },
      (draft, before, proposal, allowIncompatibleChanges) => {
        verifyReplaySchema(before, draft.metadata.state);
        draft.applySchemaProposal(proposal, allowIncompatibleChanges);
      },
      this.recordOperations,
    );
  }

  get table(): IcebergTable<Location> {
    this.assertOpen();
    if (!this.io) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'This transaction only supports catalog metadata changes',
      );
    }
    return IcebergTable.fromMetadataJson(
      stringifyIcebergJson(this.metadata.state),
      this.location,
      this.io,
    );
  }

  private assertOpen(): void {
    if (!this.open) {
      throw catalogError('INVALID_OPERATION', 'REST transaction is closed');
    }
  }

  private assertReady(): void {
    this.assertOpen();
    if (this.writing) {
      throw catalogError(
        'INVALID_OPERATION',
        'Await the pending transaction operation before starting another',
      );
    }
  }

  updateSchema(input: SchemaInput | SchemaEdit): void {
    this.schemaOperations.updateSchema(input);
  }

  private applySchemaProposal(
    proposal: Schema,
    allowIncompatibleChanges: boolean,
  ): void {
    this.schemaOperations.applySchemaProposal(
      proposal, allowIncompatibleChanges,
    );
  }

  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
  ): void {
    this.schemaOperations.updateProperties(updates, removals);
  }

  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void {
    this.schemaOperations.updatePartitionSpec(fields, settings);
  }

  updateSortOrder(
    fields: readonly SortField[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void {
    this.schemaOperations.updateSortOrder(fields, settings);
  }

  upgrade(formatVersion: UpgradeFormatVersion): void {
    this.schemaOperations.upgrade(formatVersion);
  }

  async append(rows: Rows, options: AppendOptions = {}): Promise<void> {
    await this.writeRows(rows, options, 'append');
  }

  async cherryPick(
    snapshotId: LongLike,
    options: CherryPickOptions & Pick<DeleteOptions, 'signal'> = {},
  ): Promise<void> {
    this.assertReady();
    options.signal?.throwIfAborted();
    if (!this.io) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST transaction cherry-pick requires file I/O',
      );
    }
    const selected = asLong(snapshotId, 'snapshotId');
    const settings = { ...options };
    const { planCherryPick } =
      await import('../../../table/cherry-pick/index.js');
    const plan = await planCherryPick(
      this.io, this.metadata.state, selected, settings,
    );
    options.signal?.throwIfAborted();
    if ('fastForward' in plan) {
      this.metadata.applyRefChanges(plan.fastForward);
      if (this.recordOperations) {
        this.operations.push((draft) => draft.cherryPick(selected, settings));
      }
      return;
    }
    await this.writeOperation(
      settings,
      async () => ({ ...plan.replay, created: [] }),
      (draft) => draft.cherryPick(selected, settings),
    );
  }

  async appendFiles(
    data: DataFiles,
    options: AppendFilesOptions = {},
  ): Promise<void> {
    const settings = snapshotSchemaGuard(options);
    await this.writeOperation(settings, async (io, table, parent) => {
      const files = await collectDataFiles(table, data, settings.signal);
      if (!files.length) {
        return;
      }
      const planned = await prepareFileAppend(
        io,
        table,
        parent,
        files,
        settings,
      );
      return {
        ...planned,
        removed: [],
        created: [],
        stageOnly: settings.stageOnly === true,
      };
    });
  }

  async appendManifests(
    data: ManifestPaths,
    options: AppendFilesOptions = {},
  ): Promise<void> {
    const settings = snapshotSchemaGuard(options);
    await appendDraftManifests(this.maintenanceDraft(), data, settings);
  }

  async replacePartitions(
    rows: Rows,
    options: ReplacePartitionsOptions = {},
  ): Promise<void> {
    await this.writeRows(rows, options, 'partition replacement');
  }

  async overwriteFiles(
    where: Predicate,
    files: DataFiles,
    options: OverwriteFilesOptions = {},
  ): Promise<void> {
    const settings = snapshotSchemaGuard(options);
    const filter = clonePredicate(where);
    await this.writeOperation(settings, (io, table) =>
      prepareFileOverwrite(io, table, filter, files, settings),
    );
  }

  private writeRows(
    rows: Rows, options: ReplacePartitionsOptions, operation: RowWriteOperation,
  ): Promise<void> {
    const settings = snapshotRowWriteOptions(options);
    return this.writeOperation(settings, prepareRowWrite(
      rows, settings, operation, this.base.metadata,
    ));
  }

  async deleteWhere(
    where: Predicate,
    options: RowDeleteOptions = {},
  ): Promise<void> {
    const settings = { ...options };
    const filter = clonePredicate(where);
    await this.writeOperation(settings, (io, table, _, root) =>
      preparePredicateDelete(io, table, root, filter, settings),
    );
  }

  async removeFiles(
    paths: Iterable<string, unknown, unknown>,
    options: DeleteOptions = {},
  ): Promise<void> {
    this.assertReady();
    options.signal?.throwIfAborted();
    const unique = new Set(paths);
    if (!unique.size) {
      return;
    }
    const settings = { ...options };
    await this.writeOperation(settings, (io, table) =>
      prepareRemoveFiles(io, table, unique, settings),
    );
  }

  async removeDanglingDeletes(options: DeleteOptions = {}): Promise<void> {
    const settings = { ...options };
    await this.writeOperation(settings, (io, table) =>
      prepareRemoveDanglingDeletes(io, table, settings),
    );
  }

  async deletePositions(
    input: Iterable<PositionDelete, unknown, unknown>,
    options: PositionDeleteOptions = {},
  ): Promise<void> {
    const settings = snapshotDeleteOptions(options);
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareExplicitPositionDeletes(io, table, root, input, settings),
    );
  }

  async deleteEqual(
    columns: readonly ColumnReference[],
    rows: Rows,
    options: EqualityDeleteOptions = {},
  ): Promise<void> {
    const settings = snapshotDeleteOptions(options);
    const keys = structuredClone(columns);
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareEqualityDelete(io, table, root, keys, rows, settings),
    );
  }

  rowDelta(files: FileDelta, options: RowDeltaOptions = {}): Promise<void> {
    const delta = structuredClone(files);
    const settings = { ...options };
    return this.writeOperation(settings, (io, table) =>
      prepareFileDelta(io, table, delta, settings, false),
    );
  }

  rewriteFiles(
    files: FileDelta,
    options: RewriteFilesOptions = {},
  ): Promise<void> {
    const delta = structuredClone(files);
    const settings = { ...options };
    return this.writeOperation(settings, (io, table) =>
      prepareFileDelta(io, table, delta, settings, true),
    );
  }

  async updateWhere(
    where: Predicate,
    update: RowUpdate,
    options: UpdateOptions = {},
  ): Promise<void> {
    const settings = snapshotSchemaGuard(options);
    const { filter, change } = snapshotUpdate(where, update);
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareUpdate(io, table, root, filter, change, settings),
    );
  }

  async mergeInto(rows: Rows, options: MergeOptions = {}): Promise<void> {
    const settings = snapshotMergeOptions(options);
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareMerge(io, table, root, rows, settings),
    );
  }

  async compact(options: CompactOptions = {}): Promise<void> {
    if (options.partialProgress !== undefined) {
      throw catalogError(
        'INVALID_OPERATION',
        'Partial compaction requires a committed table outside a transaction',
      );
    }
    const settings = snapshotSchemaGuard(options);
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareCompaction(io, table, root, settings),
    );
  }

  async rewritePositionDeleteFiles(
    options: RewritePositionDeleteFilesOptions = {},
  ): Promise<void> {
    const settings = { ...options };
    await this.writeOperation(settings, (io, table, _, root) =>
      preparePositionDeleteRewrite(io, table, root, settings),
    );
  }

  async convertEqualityDeletes(
    options: ConvertEqualityDeletesOptions = {},
  ): Promise<void> {
    const settings = { ...options, ...(options.paths && {
      paths: [...options.paths],
    }) };
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareEqualityDeleteConversion(io, table, root, settings),
    );
  }

  async rewriteManifests(options: RewriteManifestsOptions = {}): Promise<void> {
    const settings = { ...options };
    await rewriteDraftManifests(this.maintenanceDraft(), settings);
  }

  async finalizeV4Upgrade(options: DeleteOptions = {}): Promise<void> {
    const operationStart = this.operations.length;
    const settings = { ...options };
    this.assertReady();
    await finalizeRestV4Upgrade(this.maintenanceDraft(), settings);
    if (!this.recordOperations) {
      return;
    }
    this.operations.splice(operationStart);
    this.operations.push((draft) => draft.finalizeV4Upgrade(settings));
  }

  private maintenanceDraft() {
    return {
      table: () => this.table,
      io: this.io,
      writable: this.files !== undefined,
      guarded: this.options.metadataLocationGuard === true,
      convertEqualityDeletes: (options: DeleteOptions) =>
        this.convertEqualityDeletes(options),
      rewritePositionDeleteFiles: (options: DeleteOptions) =>
        this.rewritePositionDeleteFiles(options),
      writeOperation: (options: DeleteOptions, prepare: PrepareDraftWrite) =>
        this.writeOperation(options, prepare),
    };
  }

  private async writeOperation(
    options: DeleteOptions,
    prepare: PrepareDraftWrite,
    replay?: (draft: RestTransactionDraft<Location>) => void | Promise<void>,
  ): Promise<void> {
    this.assertReady();
    options.signal?.throwIfAborted();
    if (!this.files) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        'REST transaction row changes require writable file I/O',
      );
    }
    const base = this.metadata.state;
    this.writing = true;
    try {
      await writeDraftSnapshot(
        this.files, base, options, this.options, prepare,
        (branch, parent, receipt, planned) => {
          this.assertOpen();
          this.metadata.recordSnapshot(
            base, branch, receipt, planned.stageOnly,
          );
          if (this.recordOperations) {
            const settings = { ...options };
            this.operations.push(replay
              ? (draft) => replay(draft)
              : (draft) => draft.writeOperation(
                settings,
                replayDraftWrite(
                  this.base.metadata, draft.base.metadata, base, parent,
                  planned, settings,
                ),
              ));
          }
        },
      );
    } finally {
      this.writing = false;
    }
  }

  replayOnto(draft: RestTransactionDraft<Location>): Promise<void> {
    return replayTableOperations(
      this.base.metadata, draft.base.metadata, this.operations, draft,
    );
  }

  finish(guardTable = false) {
    return this.lifecycle.finish(guardTable);
  }

  get hasSnapshotReceipt(): boolean {
    return this.lifecycle.hasSnapshotReceipt;
  }

  referencesStagedFiles(response: RestTableResponse): boolean {
    return this.lifecycle.referencesStagedFiles(response);
  }

  get replacesTable(): boolean {
    return this.options.mode?.kind === 'replace';
  }

  matchesReceipt(response: RestTableResponse): boolean {
    return this.lifecycle.matchesReceipt(response);
  }

  matches(response: RestTableResponse): boolean {
    return this.lifecycle.matches(response);
  }

  private close(): void {
    this.open = false;
    this.files?.close();
  }

  async cleanup(retain: boolean): Promise<void> {
    await this.lifecycle.cleanup(retain);
  }
}
