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
  rows(options: Options): RowStream;
  rowBatches(options: Options): RowBatchStream;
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
> implements AsyncIterable<Row, unknown, unknown> {
  protected readonly settings: Options;
  private iterator: RowStream | undefined;
  private iteratorFinished = false;

  constructor(
    protected readonly executor: TableScanExecutor<TRow, Options>,
    options: Options,
  ) {
    this.settings = copyOptions(options);
  }

  protected copy(options: Options): TableScan<TRow, Options> {
    return new TableScan(this.executor, options);
  }

  protected nextOptions(
    options: Partial<Options> | Partial<ColumnScanOptions<TRow>>,
    selection?: 'snapshot' | 'ref' | 'asOf',
  ): Options {
    const updated = { ...this.settings, ...options };
    if (selection === 'snapshot') {
      delete updated.asOf;
      delete updated.ref;
    } else if (selection === 'ref') {
      delete updated.snapshotId;
      delete updated.asOf;
    } else if (selection === 'asOf') {
      delete updated.snapshotId;
      delete updated.ref;
    }
    return copyOptions(updated);
  }

  withOptions(options: Partial<Options>): TableScan<TRow, Options> {
    return this.copy(this.nextOptions(options));
  }

  /** Select the fields returned by the scan. */
  select(columns: readonly ColumnReference[]): TableScan<TRow, Options> {
    return this.withScanOptions({ columns });
  }

  /** Add a predicate to the scan. Repeated calls combine with `and`. */
  where(predicate: Predicate): TableScan<TRow, Options> {
    const current = this.settings.where;
    return this.withScanOptions({
      where: current
        ? { op: 'and', predicates: [current, predicate] }
        : predicate,
    });
  }

  /** Add a row callback to the scan. Repeated calls combine with `and`. */
  filter(predicate: (row: TRow) => boolean): TableScan<TRow, Options> {
    const current = this.settings.filter;
    return this.withScanOptions({
      filter: current
        ? (row) => current(row) && predicate(row)
        : predicate,
    });
  }

  /** Set the maximum number of visible rows. */
  limit(limit: LongLike): TableScan<TRow, Options> {
    return this.withScanOptions({ limit });
  }

  /** Set the maximum number of rows in each batch output. */
  batchSize(batchSize: number): TableScan<TRow, Options> {
    return this.withScanOptions({ batchSize });
  }

  /** Select a snapshot by ID. */
  useSnapshot(snapshotId: LongLike): TableScan<TRow, Options> {
    return this.withScanOptions({ snapshotId }, 'snapshot');
  }

  /** Select a branch or tag by name. */
  useRef(ref: string): TableScan<TRow, Options> {
    return this.withScanOptions({ ref }, 'ref');
  }

  /** Select the table version visible at a timestamp. */
  asOf(asOf: NonNullable<ScanOptions<TRow>['asOf']>):
    TableScan<TRow, Options> {
    return this.withScanOptions({ asOf }, 'asOf');
  }

  /** Set whether column names are resolved with exact case. */
  caseSensitive(caseSensitive: boolean): TableScan<TRow, Options> {
    return this.withScanOptions({ caseSensitive });
  }

  /** Return the configured row stream. */
  rows(): RowStream {
    return this.executor.rows(this.settings);
  }

  /** Return batches of row objects. */
  rowBatches(): RowBatchStream {
    return this.executor.rowBatches(this.settings);
  }

  /** Return batches organized by column. */
  columns(): AsyncGenerator<ColumnBatch, void, unknown> {
    return this.executor.columns(this.settings);
  }

  private rowIterator(): RowStream {
    return (this.iterator ??= this.rows());
  }

  protected withScanOptions(
    options: Partial<ColumnScanOptions<TRow>>,
    selection?: 'snapshot' | 'ref' | 'asOf',
  ): TableScan<TRow, Options> {
    return this.copy(this.nextOptions(options, selection));
  }

  async next(...args: [] | [unknown]): Promise<IteratorResult<Row, unknown>> {
    if (this.iteratorFinished) {
      return { done: true, value: undefined };
    }
    try {
      const result = await this.rowIterator().next(args[0]);
      this.iteratorFinished = result.done === true;
      return result;
    } catch (error) {
      this.iteratorFinished = true;
      throw error;
    }
  }

  async return(...args: [] | [unknown]): Promise<IteratorResult<Row, unknown>> {
    const result = await this.rowIterator().return(args[0]);
    this.iteratorFinished = result.done === true;
    return result;
  }

  async throw(error?: unknown): Promise<IteratorResult<Row, unknown>> {
    try {
      const result = await this.rowIterator().throw(error);
      this.iteratorFinished = result.done === true;
      return result;
    } catch (thrown) {
      this.iteratorFinished = true;
      throw thrown;
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<Row, unknown, unknown> {
    if (this.iteratorFinished) {
      this.iterator = undefined;
      this.iteratorFinished = false;
    }
    return this;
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
    options: Options,
  ) {
    super(plannedExecutor, options);
  }

  private update(
    options: Partial<Options> | Partial<ColumnScanOptions<TRow>>,
    selection?: 'snapshot' | 'ref' | 'asOf',
  ): IcebergTableScan<TRow, Options> {
    return new IcebergTableScan(
      this.plannedExecutor,
      this.nextOptions(options, selection),
    );
  }

  override withOptions(
    options: Partial<Options>,
  ): IcebergTableScan<TRow, Options> {
    return this.update(options);
  }

  override select(
    columns: readonly ColumnReference[],
  ): IcebergTableScan<TRow, Options> {
    return this.update({ columns });
  }

  override where(predicate: Predicate): IcebergTableScan<TRow, Options> {
    const current = this.settings.where;
    return this.update({
      where: current
        ? { op: 'and', predicates: [current, predicate] }
        : predicate,
    });
  }

  override filter(
    predicate: (row: TRow) => boolean,
  ): IcebergTableScan<TRow, Options> {
    const current = this.settings.filter;
    return this.update({
      filter: current
        ? (row) => current(row) && predicate(row)
        : predicate,
    });
  }

  override limit(limit: LongLike): IcebergTableScan<TRow, Options> {
    return this.update({ limit });
  }

  override batchSize(batchSize: number): IcebergTableScan<TRow, Options> {
    return this.update({ batchSize });
  }

  override useSnapshot(snapshotId: LongLike): IcebergTableScan<TRow, Options> {
    return this.update({ snapshotId }, 'snapshot');
  }

  override useRef(ref: string): IcebergTableScan<TRow, Options> {
    return this.update({ ref }, 'ref');
  }

  override asOf(
    asOf: NonNullable<ScanOptions<TRow>['asOf']>,
  ): IcebergTableScan<TRow, Options> {
    return this.update({ asOf }, 'asOf');
  }

  override caseSensitive(
    caseSensitive: boolean,
  ): IcebergTableScan<TRow, Options> {
    return this.update({ caseSensitive });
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

function copyOptions<
  TRow extends object,
  Options extends ColumnScanOptions<TRow>,
>(options: Options): Options {
  const copy: Options = { ...options };
  if (copy.columns !== undefined) {
    Object.assign(copy, { columns: [...copy.columns] });
  }
  if ('statsFields' in copy && isStringArray(copy.statsFields)) {
    Object.assign(copy, { statsFields: [...copy.statsFields] });
  }
  if (copy.where !== undefined) {
    Object.assign(copy, { where: structuredClone(copy.where) });
  }
  return copy;
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) &&
    value.every((item: unknown) => typeof item === 'string');
}
