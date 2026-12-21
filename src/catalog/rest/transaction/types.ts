import type { UpgradeFormatVersion } from '../../../metadata/schema/values.js';
import type {
  AppendFilesOptions, DataFiles, ManifestPaths,
} from '../../../write/append/index.js';
import type { TableIdentifier } from '../../types.js';
import type { CompactOptions } from '../../../maintenance/compaction/index.js';
import type {
  DeleteOptions, PositionDelete, PositionDeleteOptions, RowDeleteOptions,
} from '../../../write/delete/index.js';
import type { EqualityDeleteOptions } from '../../../write/delete/equality.js';
import type { ColumnReference } from '../../../metadata/schema/fields.js';
import type {
  FileDelta, RewriteFilesOptions, RowDeltaOptions,
} from '../../../write/file-delta/index.js';
import type { IcebergTable } from '../../../table/iceberg-table.js';
import type { LongLike, PartitionFieldUpdate, SchemaInput, SortField }
  from '../../../metadata/index.js';
import type { MergeOptions } from '../../../write/merge/index.js';
import type { OverwriteFilesOptions } from '../../../write/overwrite-files.js';
import type { Predicate } from '../../../predicate/index.js';
import type {
  RewriteManifestsOptions,
} from '../../../maintenance/manifests/rewrite.js';
import type { RewritePositionDeleteFilesOptions }
  from '../../../maintenance/deletes/position-rewrite.js';
import type { ConvertEqualityDeletesOptions }
  from '../../../maintenance/deletes/equality-conversion.js';
import type { SchemaEdit } from '../../../schema-update/index.js';
import type { RowUpdate, UpdateOptions } from '../../../write/update.js';
import type { SnapshotWriteOptions } from '../../../write/control.js';
import type {
  AppendOptions, ReplacePartitionsOptions, Rows,
} from '../../../write/index.js';
import type { CherryPickOptions } from '../../../table/cherry-pick/index.js';

interface TransactionMetadataEdits {
  updateSchema(schema: SchemaInput | SchemaEdit): void;
  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
  ): void;
  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void;
  updateSortOrder(
    fields: readonly SortField[],
    settings?: Pick<SnapshotWriteOptions, 'transformResolver'>,
  ): void;
  upgrade(formatVersion: UpgradeFormatVersion): void;
}

interface TransactionWrites {
  append(rows: Rows, options?: AppendOptions): Promise<void>;
  appendFiles(files: DataFiles, options?: AppendFilesOptions): Promise<void>;
  appendManifests(
    manifests: ManifestPaths,
    options?: AppendFilesOptions,
  ): Promise<void>;
  overwriteFiles(
    where: Predicate,
    files: DataFiles,
    options?: OverwriteFilesOptions,
  ): Promise<void>;
  rowDelta(files: FileDelta, options?: RowDeltaOptions): Promise<void>;
  rewriteFiles(files: FileDelta, options?: RewriteFilesOptions): Promise<void>;
  replacePartitions(
    rows: Rows,
    options?: ReplacePartitionsOptions,
  ): Promise<void>;
  deleteWhere(where: Predicate, options?: RowDeleteOptions): Promise<void>;
  removeFiles(
    paths: Iterable<string, unknown, unknown>,
    options?: DeleteOptions,
  ): Promise<void>;
  removeDanglingDeletes(options?: DeleteOptions): Promise<void>;
  deletePositions(
    input: Iterable<PositionDelete, unknown, unknown>,
    options?: PositionDeleteOptions,
  ): Promise<void>;
  deleteEqual(
    columns: readonly ColumnReference[],
    rows: Rows,
    options?: EqualityDeleteOptions,
  ): Promise<void>;
  updateWhere(
    where: Predicate,
    update: RowUpdate,
    options?: UpdateOptions,
  ): Promise<void>;
  mergeInto(rows: Rows, options?: MergeOptions): Promise<void>;
}

interface TransactionMaintenance {
  compact(options?: CompactOptions): Promise<void>;
  rewritePositionDeleteFiles(
    options?: RewritePositionDeleteFilesOptions,
  ): Promise<void>;
  convertEqualityDeletes(
    options?: ConvertEqualityDeletesOptions,
  ): Promise<void>;
  rewriteManifests(options?: RewriteManifestsOptions): Promise<void>;
  finalizeV4Upgrade(options?: DeleteOptions): Promise<void>;
}

export interface RestTransaction<Location extends string | undefined = string>
  extends TransactionMetadataEdits, TransactionWrites, TransactionMaintenance {
  readonly table: IcebergTable<Location>;
  cherryPick(
    snapshotId: LongLike,
    options?: CherryPickOptions & Pick<DeleteOptions, 'signal'>,
  ): Promise<void>;
}

export interface RestMultiTableTransaction {
  table(identifier: TableIdentifier): RestTransaction;
}
