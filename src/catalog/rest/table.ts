import type { RestBatchScanOptions, RestCountRowsOptions }
  from './scan/types.js';
import { tableScanOutput } from '../../scan/output/table.js';
import type { ColumnOutput, LazyColumnOutput }
  from '../../scan/output/table.js';
import { deferredRead } from '../../io/files/file-io.js';
import { parseMetadataObject, schemaFor } from '../../metadata/index.js';
import { frozenSnapshot } from '../../metadata/snapshot/frozen.js';
import type {
  DeepReadonly,
  FormatVersion,
  PartitionFieldUpdate,
  Schema,
  SchemaInput,
  TableMetadata,
  ValidatedTableMetadata,
}
  from '../../metadata/index.js';
import type { RestScanOptions } from './scan/index.js';
import { scanNeedsCancellation } from '../../scan/planning/options.js';
import { TableScan } from '../../scan/builder.js';
import { copyScanOptions } from '../../scan/copy-options.js';
import type { ColumnBatch, ScanOutput } from '../../scan/output/index.js';
import type {
  MetadataScanOptions, MetadataTableRows, MetadataTableType,
} from '../../metadata-tables/index.js';
import type { Row, RowBatchStream, RowStream } from '../../rows/index.js';
import {
  currentPartitionSpec,
  currentSnapshot,
  tableLocation,
  tableProperties,
  tableRefs,
  tableUuid,
} from '../../table/metadata-accessors.js';
import type {
  PartitionSpecUpdateOptions, TableMetadataUpdates, TableWrites,
} from '../api.js';
import type { CatalogOperationOptions } from '../types.js';
import type { SchemaEdit } from '../../schema-update/index.js';
import type { AppendFilesOptions, DataFiles, ManifestPaths }
  from '../../write/append/index.js';
import type {
  DeleteOptions,
  PositionDelete,
  PositionDeleteOptions,
  PredicateDeleteOptions,
} from '../../write/delete/index.js';
import type { EqualityDeleteOptions }
  from '../../write/delete/equality.js';
import type {
  FileDelta,
  RewriteFilesOptions,
  RowDeltaOptions,
} from '../../write/file-delta/index.js';
import type { MergeOptions } from '../../write/merge/index.js';
import type { OverwriteFilesOptions } from '../../write/overwrite-files.js';
import type { Predicate } from '../../predicate/index.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type { RowUpdate, UpdateOptions } from '../../write/update.js';
import type {
  AppendOptions,
  ReplacePartitionsOptions,
  Rows,
} from '../../write/index.js';

type SnapshotReader = <T>(
  options: RestScanOptions<object>,
  output: (schema: Schema, version: FormatVersion) => ScanOutput<T>,
) => Promise<AsyncGenerator<T, void, unknown>>;

type MetadataReader = <K extends MetadataTableType>(
  type: K,
  options: MetadataScanOptions,
) => AsyncGenerator<MetadataTableRows[K], void, unknown>;

export type RestTableWrites =
  TableWrites<RestTable> & TableMetadataUpdates<RestTable> &
  Pick<RestTable, 'deleteWhereWithCount'>;

export class RestTableReader {
  readonly #read: SnapshotReader;

  constructor(read: SnapshotReader) {
    this.#read = read;
  }

  scan(
    options: RestBatchScanOptions = {},
  ): TableScan<Row, RestBatchScanOptions> {
    return new TableScan({
      rows: <TOutput extends object = Row>(
        settings: RestBatchScanOptions,
      ) => this.scanRows<Row, TOutput>(settings),
      rowBatches: <TOutput extends object = Row>(
        settings: RestBatchScanOptions,
      ) => this.scanRowsBatched<TOutput>(settings),
      columns: (settings) => this.scanColumns(settings),
    }, options);
  }

  private scanRows<
    TRow extends object = Row,
    TOutput extends object = TRow,
  >(
    options: RestScanOptions<TRow> = {},
  ): RowStream<TOutput> {
    return deferredRead(
      options,
      async (settings) => {
        const { streamScanRows } = await import('../../scan/index.js');
        const read = this.#read;
        return streamScanRows<TRow, TOutput>(
          settings,
          async function* <T>(output: ScanOutput<T>) {
            yield* await read(settings, () => output);
          },
        );
      },
      scanNeedsCancellation(options),
    );
  }

  scanRowBatches(
    options: RestBatchScanOptions = {},
  ): RowBatchStream {
    return this.scanRowsBatched<Row>(copyScanOptions(options));
  }

  private scanRowsBatched<TOutput extends object>(
    options: RestBatchScanOptions,
  ): RowBatchStream<TOutput> {
    return deferredRead(
      options,
      async (settings) => {
        const { streamScanRowBatches } = await import('../../scan/index.js');
        const read = this.#read;
        return streamScanRowBatches<Row, TOutput>(
          settings,
          async function* <T>(output: ScanOutput<T>) {
            yield* await read(settings, () => output);
          },
        );
      },
      scanNeedsCancellation(options),
    );
  }

  scanColumns(
    options: RestBatchScanOptions = {},
  ): AsyncGenerator<ColumnBatch, void, unknown> {
    return deferredRead(
      copyScanOptions(options),
      async ({ batchSize, ...settings }) => {
        const { columnScanOutput } = await import('../../scan/output/index.js');
        const output = columnScanOutput(
          batchSize,
          settings.signal,
          settings.limit,
        );
        return this.#read(settings, () => output);
      },
      scanNeedsCancellation(options),
    );
  }

  /** @internal */
  [tableScanOutput]<T>(
    options: RestBatchScanOptions,
    output: ColumnOutput<T> | LazyColumnOutput<T>,
  ): AsyncGenerator<T, void, unknown> {
    return deferredRead(copyScanOptions(options), async (settings) => {
      const makeOutput = typeof output === 'function'
        ? output : await output.load();
      return this.#read(settings, (schema, version) =>
        makeOutput(schema, settings, version));
    });
  }

  async countRows(
    options: RestCountRowsOptions = {},
  ): Promise<bigint> {
    const settings = copyScanOptions(options);
    const { countScanRows } = await import('../../scan/index.js');
    const read = this.#read;
    return countScanRows(settings, async function* (scoped, output) {
      yield* await read(scoped, () => output);
    });
  }
}

export class RestTable extends RestTableReader {
  readonly supportsEqualSignedZeroMergeKeys = true;
  readonly #metadataSnapshot: DeepReadonly<ValidatedTableMetadata>;
  readonly #schemaSnapshot: DeepReadonly<Schema>;
  readonly #reload: (signal?: AbortSignal) => Promise<RestTable>;
  readonly #writes: RestTableWrites;
  readonly #readMetadata: MetadataReader;

  constructor(
    read: SnapshotReader,
    state: TableMetadata,
    readonly metadataLocation: string,
    reload: (signal?: AbortSignal) => Promise<RestTable>,
    writes: RestTableWrites,
    readMetadata: MetadataReader,
  ) {
    super(read);
    this.#metadataSnapshot = frozenSnapshot(parseMetadataObject(state));
    const schema = schemaFor(this.#metadataSnapshot);
    this.#schemaSnapshot = Object.isFrozen(schema)
      ? schema
      : frozenSnapshot(schema);
    this.#reload = reload;
    this.#writes = writes;
    this.#readMetadata = readMetadata;
  }

  /** Cached metadata snapshot. Clone it before making edits. */
  get metadata(): DeepReadonly<ValidatedTableMetadata> {
    return this.#metadataSnapshot;
  }

  /** Cached schema snapshot. Clone it before making edits. */
  get schema(): DeepReadonly<Schema> {
    return this.#schemaSnapshot;
  }

  currentSnapshot(): ReturnType<typeof currentSnapshot> {
    return currentSnapshot(this.#metadataSnapshot);
  }

  spec(): ReturnType<typeof currentPartitionSpec> {
    return currentPartitionSpec(this.#metadataSnapshot);
  }

  properties(): Readonly<Record<string, string>> {
    return tableProperties(this.#metadataSnapshot);
  }

  location(): string {
    return tableLocation(this.#metadataSnapshot);
  }

  uuid(): string | undefined {
    return tableUuid(this.#metadataSnapshot);
  }

  refs(): ReturnType<typeof tableRefs> {
    return tableRefs(this.#metadataSnapshot);
  }

  scanMetadata<K extends MetadataTableType>(
    type: K,
    options: MetadataScanOptions = {},
  ): AsyncGenerator<MetadataTableRows[K], void, unknown> {
    return this.#readMetadata(type, { ...options });
  }

  refresh(
    options: { signal?: AbortSignal | undefined } = {},
  ): Promise<RestTable> {
    return this.#reload(options.signal);
  }

  updateSchema(
    schema: SchemaInput | SchemaEdit,
    options?: CatalogOperationOptions,
  ): Promise<RestTable> {
    return this.#writes.updateSchema(schema, options);
  }

  updateProperties(
    updates: Record<string, string>,
    removals?: readonly string[],
    options?: CatalogOperationOptions,
  ): Promise<RestTable> {
    return this.#writes.updateProperties(updates, removals, options);
  }

  updatePartitionSpec(
    fields: readonly PartitionFieldUpdate[],
    options?: PartitionSpecUpdateOptions,
  ): Promise<RestTable> {
    return this.#writes.updatePartitionSpec(fields, options);
  }

  append(rows: Rows, options: AppendOptions = {}): Promise<RestTable> {
    return this.#writes.append(rows, options);
  }

  appendFiles(
    data: DataFiles,
    options: AppendFilesOptions = {},
  ): Promise<RestTable> {
    return this.#writes.appendFiles(data, options);
  }

  appendManifests(
    data: ManifestPaths,
    options: AppendFilesOptions = {},
  ): Promise<RestTable> {
    return this.#writes.appendManifests(data, options);
  }

  replacePartitions(
    rows: Rows,
    options: ReplacePartitionsOptions = {},
  ): Promise<RestTable> {
    return this.#writes.replacePartitions(rows, options);
  }

  overwriteFiles(
    where: Predicate,
    files: DataFiles,
    options: OverwriteFilesOptions = {},
  ): Promise<RestTable> {
    return this.#writes.overwriteFiles(where, files, options);
  }

  deleteWhere(
    where: Predicate,
    options: PredicateDeleteOptions = {},
  ): Promise<RestTable> {
    return this.#writes.deleteWhere(where, options);
  }

  /** Return the visible rows matched by the successful delete plan. */
  deleteWhereWithCount(
    where: Predicate,
    options: PredicateDeleteOptions = {},
  ): Promise<{ table: RestTable; rowsAffected: bigint }> {
    return this.#writes.deleteWhereWithCount(where, options);
  }

  updateWhere(
    where: Predicate,
    update: RowUpdate,
    options: UpdateOptions = {},
  ): Promise<RestTable> {
    return this.#writes.updateWhere(where, update, options);
  }

  deletePositions(
    input: Iterable<PositionDelete, unknown, unknown>,
    options: PositionDeleteOptions = {},
  ): Promise<RestTable> {
    return this.#writes.deletePositions(input, options);
  }

  deleteEqual(
    columns: readonly ColumnReference[],
    rows: Rows,
    options: EqualityDeleteOptions = {},
  ): Promise<RestTable> {
    return this.#writes.deleteEqual(columns, rows, options);
  }

  rowDelta(
    files: FileDelta,
    options: RowDeltaOptions = {},
  ): Promise<RestTable> {
    return this.#writes.rowDelta(files, options);
  }

  rewriteFiles(
    files: FileDelta,
    options: RewriteFilesOptions = {},
  ): Promise<RestTable> {
    return this.#writes.rewriteFiles(files, options);
  }

  mergeInto(rows: Rows, options: MergeOptions = {}): Promise<RestTable> {
    return this.#writes.mergeInto(rows, options);
  }

  removeFiles(
    paths: Iterable<string, unknown, unknown>,
    options: DeleteOptions = {},
  ): Promise<RestTable> {
    return this.#writes.removeFiles(paths, options);
  }

  removeDanglingDeletes(
    options: DeleteOptions = {},
  ): Promise<RestTable> {
    return this.#writes.removeDanglingDeletes(options);
  }
}
