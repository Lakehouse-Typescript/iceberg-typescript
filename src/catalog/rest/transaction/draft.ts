import { assertNoReadRestrictions } from '../catalog/restriction-shape.js';
import {
  collectDataFiles, prepareFileAppend,
} from '../../../write/append/file-import.js';
import type {
  AppendFilesOptions, DataFiles, ManifestPaths,
} from '../../../write/append/index.js';
import { prepareCompaction, type CompactOptions }
  from '../../../maintenance/compact.js';
import { prepareRemoveDanglingDeletes }
  from '../../../maintenance/dangling-deletes.js';
import {
  prepareExplicitPositionDeletes, preparePredicateDelete, prepareRemoveFiles,
} from '../../../write/delete/index.js';
import type {
  DeleteOptions, PositionDelete, PositionDeleteOptions, RowDeleteOptions,
} from '../../../write/delete/index.js';
import {
  prepareEqualityDelete, type EqualityDeleteOptions,
} from '../../../write/delete/equality.js';
import { IcebergError } from '../../../errors.js';
import type { ColumnReference } from '../../../metadata/fields.js';
import { prepareFileDelta } from '../../../write/file-delta/prepare.js';
import type {
  FileDelta, RewriteFilesOptions, RowDeltaOptions,
} from '../../../write/file-delta/index.js';
import type { FileIO, WritableFileIO } from '../../../io/file-io.js';
import { IcebergTable } from '../../../table/iceberg-table.js';
import { stringifyIcebergJson } from '../../../metadata/index.js';
import type {
  PartitionFieldInput, Schema, SortField, UpgradeFormatVersion,
} from '../../../metadata/index.js';
import { prepareMerge, type MergeOptions } from '../../../write/merge/index.js';
import { prepareFileOverwrite, type OverwriteFilesOptions }
  from '../../../write/overwrite-files.js';
import type { Predicate } from '../../../predicate/index.js';
import type { RestTableResponse } from '../types.js';
import type {
  RewriteManifestsOptions,
} from '../../../maintenance/rewrite-manifests.js';
import {
  appendDraftManifests, finalizeRestV4Upgrade, rewriteDraftManifests,
} from './operations.js';
import {
  preparePositionDeleteRewrite, type RewritePositionDeleteFilesOptions,
} from '../../../maintenance/rewrite-position-deletes.js';
import {
  prepareEqualityDeleteConversion, type ConvertEqualityDeletesOptions,
} from '../../../maintenance/convert-equality-deletes.js';
import type { RowWriteOperation } from '../../../write/row-write-plan.js';
import type { SchemaEdit } from '../../../schema-update/index.js';
import { proposeSchemaEdit } from '../../../schema-update/index.js';
import { TransactionFiles } from '../../../commit/transaction-files.js';
import {
  prepareUpdate, type RowUpdate, type UpdateOptions,
} from '../../../write/update.js';
import type { SnapshotWriteOptions } from '../../../write/control.js';
import type {
  AppendOptions, ReplacePartitionsOptions, Rows,
} from '../../../write/index.js';
import {
  RestDraftMetadata, replayTableOperations, verifyReplaySchema,
  type RestDraftOptions,
} from './metadata.js';
import {
  finishDraft, matchesDraft, matchesSnapshotReceipt, matchesSnapshots,
  referencesStagedFiles,
} from './receipt.js';
import { prepareRowWrite } from './row-write.js';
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
      throw new IcebergError(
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
  }

  get table(): IcebergTable<Location> {
    this.assertOpen();
    if (!this.io) {
      throw new IcebergError(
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
      throw new IcebergError('INVALID_OPERATION', 'REST transaction is closed');
    }
  }

  private assertReady(): void {
    this.assertOpen();
    if (this.writing) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Await the pending transaction operation before starting another',
      );
    }
  }

  updateSchema(input: Schema | SchemaEdit): void {
    this.assertReady();
    const before = this.metadata.state;
    const proposal = typeof input === 'function'
      ? proposeSchemaEdit(before, input) : structuredClone(input);
    if (!proposal) {
      return;
    }
    const properties = this.metadata.updateSchema(proposal);
    if (properties) {
      this.metadata.updateProperties(properties.updates, properties.removals);
    }
    if (this.recordOperations && this.metadata.state !== before) {
      this.operations.push((draft) => {
        verifyReplaySchema(before, draft.metadata.state);
        draft.updateSchema(proposal);
      });
    }
  }

  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
  ): void {
    this.assertReady();
    this.metadata.updateProperties(updates, removals);
    if (this.recordOperations) {
      const set = { ...updates };
      const remove = removals?.slice();
      this.operations.push((draft) => draft.updateProperties(set, remove));
    }
  }

  updatePartitionSpec(
    fields: readonly PartitionFieldInput[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void {
    this.assertReady();
    this.metadata.updatePartitionSpec(fields, settings);
    if (this.recordOperations) {
      const input = structuredClone(fields);
      const options = settings && { ...settings };
      this.operations.push((draft) =>
        draft.updatePartitionSpec(input, options),
      );
    }
  }

  updateSortOrder(
    fields: readonly SortField[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void {
    this.assertReady();
    this.metadata.updateSortOrder(fields, settings);
    if (this.recordOperations) {
      const input = structuredClone(fields);
      const options = settings && { ...settings };
      this.operations.push((draft) => draft.updateSortOrder(input, options));
    }
  }

  upgrade(formatVersion: UpgradeFormatVersion): void {
    this.assertReady();
    this.metadata.upgrade(formatVersion);
    if (this.recordOperations) {
      this.operations.push((draft) => draft.upgrade(formatVersion));
    }
  }

  async append(rows: Rows, options: AppendOptions = {}): Promise<void> {
    await this.writeRows(rows, { ...options }, 'append');
  }

  async appendFiles(
    data: DataFiles,
    options: AppendFilesOptions = {},
  ): Promise<void> {
    const settings = { ...options };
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
    const settings = { ...options };
    await appendDraftManifests(this.maintenanceDraft(), data, settings);
  }

  async replacePartitions(
    rows: Rows,
    options: ReplacePartitionsOptions = {},
  ): Promise<void> {
    await this.writeRows(rows, { ...options }, 'partition replacement');
  }

  async overwriteFiles(
    where: Predicate,
    files: DataFiles,
    options: OverwriteFilesOptions = {},
  ): Promise<void> {
    const settings = { ...options };
    const filter = structuredClone(where);
    await this.writeOperation(settings, (io, table) =>
      prepareFileOverwrite(io, table, filter, files, settings),
    );
  }

  private async writeRows(
    rows: Rows,
    options: ReplacePartitionsOptions,
    operation: RowWriteOperation,
  ): Promise<void> {
    await this.writeOperation(
      options, prepareRowWrite(rows, options, operation),
    );
  }

  async deleteWhere(
    where: Predicate,
    options: RowDeleteOptions = {},
  ): Promise<void> {
    const settings = { ...options };
    await this.writeOperation(settings, (io, table, _, root) =>
      preparePredicateDelete(io, table, root, where, settings),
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
    const settings = { ...options };
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareExplicitPositionDeletes(io, table, root, input, settings),
    );
  }

  async deleteEqual(
    columns: readonly ColumnReference[],
    rows: Rows,
    options: EqualityDeleteOptions = {},
  ): Promise<void> {
    const settings = { ...options };
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareEqualityDelete(io, table, root, columns, rows, settings),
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
    const settings = { ...options };
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareUpdate(io, table, root, where, update, settings),
    );
  }

  async mergeInto(rows: Rows, options: MergeOptions = {}): Promise<void> {
    const settings = { ...options };
    await this.writeOperation(settings, (io, table, _, root) =>
      prepareMerge(io, table, root, rows, settings),
    );
  }

  async compact(options: CompactOptions = {}): Promise<void> {
    if (options.partialProgress !== undefined) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Partial compaction requires a committed table outside a transaction',
      );
    }
    const settings = { ...options };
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
  ): Promise<void> {
    this.assertReady();
    options.signal?.throwIfAborted();
    if (!this.files) {
      throw new IcebergError(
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
            this.operations.push((draft) => draft.writeOperation(
              settings,
              replayDraftWrite(
                this.base.metadata, draft.base.metadata, base, parent, planned,
                settings,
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
    this.assertReady();
    this.close();
    return finishDraft(this.base, this.metadata, this.uuid, {
      guardTable,
      replacing: this.replacesTable,
      metadataLocationGuard: this.options.metadataLocationGuard === true,
      creating: this.options.mode?.kind === 'create',
    });
  }

  get hasSnapshotReceipt(): boolean {
    return this.metadata.receipts.length > 0;
  }

  referencesStagedFiles(response: RestTableResponse): boolean {
    return referencesStagedFiles(response, this.metadata, this.uuid);
  }

  get replacesTable(): boolean {
    return this.options.mode?.kind === 'replace';
  }

  matchesReceipt(response: RestTableResponse): boolean {
    if (!this.hasSnapshotReceipt) {
      return this.matches(response);
    }
    return matchesSnapshotReceipt(
      response, this.metadata, this.uuid, this.options,
    );
  }

  matches(response: RestTableResponse): boolean {
    return (
      matchesDraft(
        response, this.base, this.metadata, this.uuid, !!this.options.mode,
      ) &&
      matchesSnapshots(
        response, this.metadata, this.uuid,
        this.options.metadataLocationGuard === true,
      )
    );
  }

  private close(): void {
    this.open = false;
    this.files?.close();
  }

  async cleanup(retain: boolean): Promise<void> {
    this.close();
    await this.files?.cleanup(retain ? this.metadata.state : undefined);
  }
}
