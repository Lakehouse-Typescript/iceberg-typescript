import type { ColumnReference } from '../metadata/fields.js';
import type { LongLike } from '../metadata/index.js';
import type { Row, RowBatchStream, RowStream } from '../rows/index.js';
import type { Predicate } from '../predicate/index.js';
import type { ColumnBatch } from './output.js';
import type {
  ColumnScanOptions,
  ScanOptions,
} from './options.js';
import type { FileScanTask, PlanOptions } from './planning.js';
import type { PlanTasksOptions } from './planning/task-groups.js';

export interface TableScanExecutor<
  TRow extends object,
  Options extends ColumnScanOptions<TRow>,
> {
  rows(options: Options): RowStream<TRow>;
  rowBatches(options: Options): RowBatchStream<TRow>;
  columns(options: Options): AsyncGenerator<ColumnBatch, void, unknown>;
}

export interface PlannedTableScanExecutor<
  TRow extends object,
  Options extends ColumnScanOptions<TRow>,
> extends TableScanExecutor<TRow, Options> {
  planFiles(options: PlanOptions): Promise<FileScanTask[]>;
  planTasks(options: PlanTasksOptions): Promise<FileScanTask[][]>;
}

/**
 * An immutable scan configuration that can be iterated as rows or executed
 * with another scan output.
 */
export class TableScan<
  TRow extends object = Row,
  Options extends ColumnScanOptions<TRow> = ColumnScanOptions<TRow>,
> implements AsyncIterable<TRow> {
  protected readonly settings: Options;
  private iterator?: RowStream<TRow>;

  constructor(
    protected readonly executor: TableScanExecutor<TRow, Options>,
    options: Options = {} as Options,
  ) {
    this.settings = copyOptions(options);
  }

  /** Return a scan with these options applied. */
  protected copy(options: Options): this {
    return new TableScan(this.executor, options) as this;
  }

  withOptions(options: Partial<Options>): this {
    return this.copy(
      copyOptions({ ...this.settings, ...options } as Options),
    );
  }

  /** Select the fields returned by the scan. */
  select(columns: readonly ColumnReference[]): this {
    return this.withOptions({ columns } as Partial<Options>);
  }

  /** Add a predicate to the scan. Repeated calls combine with `and`. */
  where(predicate: Predicate): this {
    const current = this.settings.where;
    return this.withOptions({
      where: current
        ? { op: 'and', predicates: [current, predicate] }
        : predicate,
    } as Partial<Options>);
  }

  /** Add a row callback to the scan. Repeated calls combine with `and`. */
  filter(predicate: (row: TRow) => boolean): this {
    const current = this.settings.filter;
    return this.withOptions({
      filter: current
        ? (row) => current(row) && predicate(row)
        : predicate,
    } as Partial<Options>);
  }

  /** Set the maximum number of visible rows. */
  limit(limit: LongLike): this {
    return this.withOptions({ limit } as Partial<Options>);
  }

  /** Set the maximum number of rows in each batch output. */
  batchSize(batchSize: number): this {
    return this.withOptions({ batchSize } as Partial<Options>);
  }

  /** Select a snapshot by ID. */
  useSnapshot(snapshotId: LongLike): this {
    return this.withOptions(
      { snapshotId, asOf: undefined, ref: undefined } as Partial<Options>,
    );
  }

  /** Select a branch or tag by name. */
  useRef(ref: string): this {
    return this.withOptions(
      { snapshotId: undefined, asOf: undefined, ref } as Partial<Options>,
    );
  }

  /** Select the table version visible at a timestamp. */
  asOf(asOf: NonNullable<ScanOptions<TRow>['asOf']>):
    this {
    return this.withOptions(
      { snapshotId: undefined, ref: undefined, asOf } as Partial<Options>,
    );
  }

  /** Set whether column names are resolved with exact case. */
  caseSensitive(caseSensitive: boolean): this {
    return this.withOptions({ caseSensitive } as Partial<Options>);
  }

  /** Return the configured row stream. */
  rows(): RowStream<TRow> {
    return this.executor.rows(this.settings);
  }

  /** Return batches of row objects. */
  rowBatches(): RowBatchStream<TRow> {
    return this.executor.rowBatches(this.settings);
  }

  /** Return batches organized by column. */
  columns(): AsyncGenerator<ColumnBatch, void, unknown> {
    return this.executor.columns(this.settings);
  }

  private rowIterator(): RowStream<TRow> {
    return (this.iterator ??= this.rows());
  }

  next(...args: [] | [unknown]): Promise<IteratorResult<TRow, unknown>> {
    return this.rowIterator().next(...args);
  }

  return(...args: [] | [unknown]): Promise<IteratorResult<TRow, unknown>> {
    return this.rowIterator().return(...args);
  }

  throw(error?: unknown): Promise<IteratorResult<TRow, unknown>> {
    return this.rowIterator().throw(error);
  }

  [Symbol.asyncIterator](): AsyncIterator<TRow> {
    return this.rows()[Symbol.asyncIterator]();
  }
}

/** A table scan builder that also exposes file planning. */
export class IcebergTableScan<
  TRow extends object = Row,
  Options extends ColumnScanOptions<TRow> = ColumnScanOptions<TRow>,
> extends TableScan<TRow, Options> {
  constructor(
    private readonly plannedExecutor:
      PlannedTableScanExecutor<TRow, Options>,
    options: Options = {} as Options,
  ) {
    super(plannedExecutor, options);
  }

  protected override copy(options: Options): this {
    return new IcebergTableScan(
      this.plannedExecutor,
      options,
    ) as this;
  }

  /** Plan data and delete files for this scan. */
  planFiles(): Promise<FileScanTask[]> {
    return this.plannedExecutor.planFiles(this.settings);
  }

  /** Plan files and group them by estimated read cost. */
  planTasks(): Promise<FileScanTask[][]> {
    return this.plannedExecutor.planTasks(this.settings);
  }
}

function copyOptions<Options extends object>(options: Options): Options {
  const copy = { ...options };
  if ('columns' in copy && Array.isArray(copy.columns)) {
    Object.assign(copy, { columns: [...copy.columns] });
  }
  if ('statsFields' in copy && Array.isArray(copy.statsFields)) {
    Object.assign(copy, { statsFields: [...copy.statsFields] });
  }
  if ('where' in copy && copy.where !== undefined) {
    Object.assign(copy, { where: structuredClone(copy.where) });
  }
  return copy as Options;
}
