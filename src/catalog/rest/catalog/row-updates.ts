import type { TableIdentifier } from '../../types.js';
import type { TableWrites } from '../../api.js';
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
import type { RestTableResponse } from '../types.js';
import type { RestTable } from '../table.js';
import type { RowUpdate, UpdateOptions } from '../../../write/update.js';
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
    tableHandle: (response: RestTableResponse) => RestTable,
  ): TableWrites<RestTable> {
    return bindRestTableWrites(this, id, tableHandle);
  }

  /** @internal */
  async overwriteFiles(
    id: TableIdentifier,
    where: Predicate,
    files: DataFiles,
    options: OverwriteFilesOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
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
    options: PredicateDeleteOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const filter = clonePredicate(where);
    const { preparePredicateDelete } =
      await import('../../../write/delete/index.js');
    return this.applyRowChange(
      id,
      settings,
      (io, base, root) =>
        preparePredicateDelete(io, base, root, filter, settings),
      settings.conflict === 'delete-latest' ? 'replan' : 'rebase',
    );
  }

  /** @internal */
  async removeFiles(
    id: TableIdentifier,
    paths: Iterable<string, unknown, unknown>,
    options: DeleteOptions = {},
  ): Promise<RestTableResponse> {
    options.signal?.throwIfAborted();
    const unique = new Set(paths);
    if (!unique.size) {
      return this.loadTableMetadata(id, { signal: options.signal });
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
    options: DeleteOptions = {},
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
    options: PositionDeleteOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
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
    options: EqualityDeleteOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const { prepareEqualityDelete } =
      await import('../../../write/delete/equality.js');
    return this.applyRowChange(
      id, settings,
      (io, base, root) =>
        prepareEqualityDelete(io, base, root, columns, rows, settings),
      'rebase',
    );
  }

  /** @internal */
  rowDelta(
    id: TableIdentifier,
    files: FileDelta,
    options: RowDeltaOptions = {},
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
    options: RewriteFilesOptions = {},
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
    options: UpdateOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const { prepareUpdate } = await import('../../../write/update.js');
    return this.applyRowChange(
      id,
      settings,
      (io, base, root) =>
        prepareUpdate(io, base, root, where, update, settings),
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
    options: MergeOptions = {},
  ): Promise<RestTableResponse> {
    const settings = { ...options };
    const { prepareMerge } = await import('../../../write/merge/index.js');
    return this.applyRowChange(
      id, settings,
      (io, base, root) => prepareMerge(io, base, root, rows, settings),
      'rebase',
    );
  }
}
