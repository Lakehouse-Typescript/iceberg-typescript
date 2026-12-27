import { snapshotSchemaGuard } from '../../../write/guards.js';
import type { TableIdentifier } from '../../types.js';
import type { DataFiles } from '../../../write/append/index.js';
import type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
} from '../../../write/delete/index.js';
import type { EqualityDeleteOptions } from '../../../write/delete/equality.js';
import type { ColumnReference } from '../../../metadata/schema/fields.js';
import type { MergeOptions } from '../../../write/merge/index.js';
import type { Predicate } from '../../../predicate/index.js';
import { clonePredicate } from '../../../predicate/clone.js';
import type { RestTableResponse, RestTableWriteOptions } from '../types.js';
import type { RestTable, RestTableWrites } from '../table.js';
import type { RowUpdate, UpdateOptions } from '../../../write/update.js';
import { snapshotDeleteOptions, snapshotMergeOptions, snapshotUpdate }
  from '../../../write/rows/change-input.js';
import type { Rows } from '../../../write/index.js';
import type {
  FileDelta,
  RewriteFilesOptions,
  RowDeltaOptions,
} from '../../../write/file-delta/index.js';
import type { OverwriteFilesOptions } from '../../../write/overwrite-files.js';
import { CatalogStagedWrites } from './staged-writes.js';
import { bindRestTableWrites } from './table-writes.js';

export abstract class CatalogRowUpdates extends CatalogStagedWrites {
  protected bindTableWrites(
    id: TableIdentifier,
    uuid: string | undefined,
    tableHandle: (response: RestTableResponse) => RestTable,
  ): RestTableWrites {
    return bindRestTableWrites(this, id, uuid, tableHandle);
  }

  /** @internal */
  async overwriteFiles(
    id: TableIdentifier,
    where: Predicate,
    files: DataFiles,
    options: RestTableWriteOptions<OverwriteFilesOptions> = {},
  ): Promise<RestTableResponse> {
    const settings = snapshotSchemaGuard(options);
    const filter = clonePredicate(where);
    const { prepareFileOverwrite } =
      await import('../../../write/overwrite-files.js');
    return this.applyRowChange(
      id,
      settings,
      (io, base) => prepareFileOverwrite(io, base, filter, files, settings),
      'rebase',
    );
  }

  /** @internal */
  async deleteWhere(
    id: TableIdentifier,
    where: Predicate,
    options: RestTableWriteOptions<PredicateDeleteOptions> = {},
  ): Promise<RestTableResponse> {
    return (await this.deleteWhereWithCount(id, where, options)).response;
  }

  /** @internal */
  async deleteWhereWithCount(
    id: TableIdentifier,
    where: Predicate,
    options: RestTableWriteOptions<PredicateDeleteOptions> = {},
  ): Promise<{ response: RestTableResponse; rowsAffected: bigint }> {
    const settings = { ...options };
    const filter = clonePredicate(where);
    const { preparePredicateDelete } =
      await import('../../../write/delete/index.js');
    let rowsAffected = 0n;
    const response = await this.applyRowChange(
      id,
      settings,
      (io, base, root) => {
        // A rebase retains the plan. A replan can match zero rows.
        rowsAffected = 0n;
        return preparePredicateDelete(
          io, base, root, filter, settings, (count) => {rowsAffected = count;},
        );
      },
      settings.conflict === 'delete-latest' ? 'replan' : 'rebase',
    );
    return { response, rowsAffected };
  }

  /** @internal */
  async removeFiles(
    id: TableIdentifier,
    paths: Iterable<string, unknown, unknown>,
    options: RestTableWriteOptions<DeleteOptions> = {},
  ): Promise<RestTableResponse> {
    options.signal?.throwIfAborted();
    const unique = new Set(paths);
    if (!unique.size) {
      return this.loadTableMetadata(id, {
        signal: options.signal,
        expectedUuid: options.expectedUuid,
      });
    }
    const settings = { ...options };
    const { prepareRemoveFiles } =
      await import('../../../write/delete/index.js');
    return this.applyRowChange(
      id, settings,
      (io, table) => prepareRemoveFiles(io, table, unique, settings),
      'rebase',
    );
  }

  /** @internal */
  async removeDanglingDeletes(
    id: TableIdentifier,
    options: RestTableWriteOptions<DeleteOptions> = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const { prepareRemoveDanglingDeletes } =
      await import('../../../maintenance/deletes/dangling.js');
    return this.applyRowChange(
      id, settings,
      (io, table) => prepareRemoveDanglingDeletes(io, table, settings),
      'replan',
    );
  }

  /** @internal */
  async deletePositions(
    id: TableIdentifier,
    input: Iterable<PositionDelete, unknown, unknown>,
    options: RestTableWriteOptions<PositionDeleteOptions> = {},
  ): Promise<RestTableResponse> {
    const settings = snapshotDeleteOptions(options);
    const { prepareExplicitPositionDeletes } =
      await import('../../../write/delete/index.js');
    return this.applyRowChange(
      id, settings,
      (io, base, root) =>
        prepareExplicitPositionDeletes(io, base, root, input, settings),
      'rebase',
    );
  }

  /** @internal */
  async deleteEqual(
    id: TableIdentifier,
    columns: readonly ColumnReference[],
    rows: Rows,
    options: RestTableWriteOptions<EqualityDeleteOptions> = {},
  ): Promise<RestTableResponse> {
    const settings = snapshotDeleteOptions(options);
    const keys = structuredClone(columns);
    const { prepareEqualityDelete } =
      await import('../../../write/delete/equality.js');
    return this.applyRowChange(
      id, settings,
      (io, base, root) =>
        prepareEqualityDelete(io, base, root, keys, rows, settings),
      'rebase',
    );
  }

  /** @internal */
  rowDelta(
    id: TableIdentifier,
    files: FileDelta,
    options: RestTableWriteOptions<RowDeltaOptions> = {},
  ): Promise<RestTableResponse> {
    const delta = structuredClone(files);
    const settings = { ...options };
    return this.applyRowChange(
      id,
      settings,
      async (io, table) =>
        (await import('../../../write/file-delta/prepare.js')).prepareFileDelta(
          io,
          table,
          delta,
          settings,
          false,
        ),
      settings.retries,
    );
  }

  /** @internal */
  rewriteFiles(
    id: TableIdentifier,
    files: FileDelta,
    options: RestTableWriteOptions<RewriteFilesOptions> = {},
  ): Promise<RestTableResponse> {
    const delta = structuredClone(files);
    const settings = { ...options };
    return this.applyRowChange(
      id,
      settings,
      async (io, table) =>
        (await import('../../../write/file-delta/prepare.js')).prepareFileDelta(
          io,
          table,
          delta,
          settings,
          true,
        ),
      settings.retries,
    );
  }

  /** @internal */
  async updateWhere(
    id: TableIdentifier,
    where: Predicate,
    update: RowUpdate,
    options: RestTableWriteOptions<UpdateOptions> = {},
  ): Promise<RestTableResponse> {
    const settings = snapshotSchemaGuard(options);
    const { filter, change } = snapshotUpdate(where, update);
    const { prepareUpdate } = await import('../../../write/update.js');
    return this.applyRowChange(
      id,
      settings,
      (io, base, root) =>
        prepareUpdate(io, base, root, filter, change, settings),
      // An UPDATE retries by planning again on the latest snapshot, so a
      // concurrent append never fails it and rows that append added under
      // the filter are updated too.
      settings.retries ?? 'replan',
    );
  }

  /** @internal */
  async mergeInto(
    id: TableIdentifier,
    rows: Rows,
    options: RestTableWriteOptions<MergeOptions> = {},
  ): Promise<RestTableResponse> {
    const settings = snapshotMergeOptions(options);
    const { prepareMerge } = await import('../../../write/merge/index.js');
    return this.applyRowChange(
      id, settings,
      (io, base, root) => prepareMerge(io, base, root, rows, settings),
      'rebase',
    );
  }
}
