import type { ColumnReference } from '../metadata/schema/fields.js';
import type { LongLike } from '../metadata/index.js';
import type { Row, RowBatchStream, RowStream } from '../rows/index.js';
import type { Predicate } from '../predicate/index.js';
import type { ProjectedRow } from './projection-types.js';
import type { ColumnBatch } from './output/index.js';
import { assertScanPredicateDepth } from './predicate-depth.js';
import type {
  ColumnScanOptions,
  ScanOptions,
} from './planning/options.js';
import type { FileScanTask, PlanOptions } from './planning/index.js';
import type { PlanTasksOptions } from './planning/task-groups.js';

export interface TableScanExecutor<
  TRow extends object,
  Options extends ColumnScanOptions<TRow>,
> {
  rows<TOutput extends object = TRow>(options: Options): RowStream<TOutput>;
  rowBatches<TOutput extends object = TRow>(
    options: Options,
  ): RowBatchStream<TOutput>;
  columns(options: Options): AsyncGenerator<ColumnBatch, void, unknown>;
}

export interface PlannedTableScanExecutor<
  TRow extends object,
  Options extends ColumnScanOptions<TRow>,
> extends TableScanExecutor<TRow, Options> {
  planFiles(options: PlanOptions): Promise<FileScanTask[]>;
  planTasks(options: PlanTasksOptions): Promise<FileScanTask[][]>;
}

type ScanFactory<
  TRow extends object,
  Options extends ColumnScanOptions<TRow>,
  Executor extends TableScanExecutor<TRow, Options>,
> = <TOutput extends object>(
  options: Options,
) => TableScan<TRow, Options, TOutput, Executor>;

type ScanOutputForOptions<TRow extends object, Current, Patch> =
  'columns' extends keyof Patch
    ? Patch extends { columns: infer Columns }
      ? Columns extends readonly ColumnReference[]
        ? ProjectedRow<TRow, Columns>
        : Columns extends undefined ? TRow : Row
      : Row
    : Current;

/**
 * An immutable scan configuration that can be iterated as rows or executed
 * with another scan output.
 */
export class TableScan<
  TRow extends object = Row,
  Options extends ColumnScanOptions<TRow> = ColumnScanOptions<TRow>,
  TOutput extends object = TRow,
  Executor extends TableScanExecutor<TRow, Options> =
    TableScanExecutor<TRow, Options>,
> implements AsyncIterable<TOutput, unknown, unknown> {
  protected readonly settings: Options;
  private iterator: RowStream<TOutput> | undefined;
  private iteratorFinished = false;
  private readonly createScan: ScanFactory<TRow, Options, Executor>;

  constructor(
    protected readonly executor: Executor,
    options: Options,
    createScan?: ScanFactory<TRow, Options, Executor>,
  ) {
    this.settings = copyOptions(options);
    this.createScan = createScan ?? (
      <TNextOutput extends object>(next: Options) =>
        new TableScan<TRow, Options, TNextOutput, Executor>(executor, next)
    );
  }

  protected copy<TNextOutput extends object = TOutput>(
    options: Options,
  ): TableScan<TRow, Options, TNextOutput, Executor> {
    return this.createScan<TNextOutput>(options);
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

  withOptions<const Patch extends Partial<Options>>(
    options: Patch,
  ): TableScan<
    TRow,
    Options,
    ScanOutputForOptions<TRow, TOutput, Patch>,
    Executor
  > {
    return this.copy<ScanOutputForOptions<TRow, TOutput, Patch>>(
      this.nextOptions(options),
    );
  }

  /** Select the fields returned by the scan. */
  select<const Columns extends readonly ColumnReference[]>(
    columns: Columns,
  ): TableScan<TRow, Options, ProjectedRow<TRow, Columns>, Executor> {
    return this.withScanOptions<ProjectedRow<TRow, Columns>>({ columns });
  }

  /** Add a predicate to the scan. Repeated calls combine with `and`. */
  where(predicate: Predicate): TableScan<TRow, Options, TOutput, Executor> {
    const current = this.settings.where;
    return this.withScanOptions({
      where: current
        ? { op: 'and', predicates: [current, predicate] }
        : predicate,
    });
  }

  /** Add an Iceberg expression or row callback to the scan. */
  filter(
    predicate: Predicate,
  ): TableScan<TRow, Options, TOutput, Executor>;
  filter(
    predicate: (row: TRow) => boolean,
  ): TableScan<TRow, Options, TOutput, Executor>;
  filter(
    predicate: Predicate | ((row: TRow) => boolean),
  ): TableScan<TRow, Options, TOutput, Executor> {
    if (typeof predicate !== 'function') {
      return this.where(predicate);
    }
    const current = this.settings.filter;
    return this.withScanOptions({
      filter: current
        ? (row) => current(row) && predicate(row)
        : predicate,
    });
  }

  /** Set the maximum number of visible rows. */
  limit(limit: LongLike): TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ limit });
  }

  /** Set the advisory row target sent to a REST planner. */
  minRowsRequested(
    minRowsRequested: LongLike,
  ): TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ minRowsRequested });
  }

  /** Set the maximum number of rows in each batch output. */
  batchSize(batchSize: number): TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ batchSize });
  }

  /** Select a snapshot by ID. */
  useSnapshot(
    snapshotId: LongLike,
  ): TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ snapshotId }, 'snapshot');
  }

  /** Select a branch or tag by name. */
  useRef(ref: string): TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ ref }, 'ref');
  }

  /** Select the table version visible at a timestamp. */
  asOf(asOf: NonNullable<ScanOptions<TRow>['asOf']>):
    TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ asOf }, 'asOf');
  }

  /** Set whether column names are resolved with exact case. */
  caseSensitive(
    caseSensitive: boolean,
  ): TableScan<TRow, Options, TOutput, Executor> {
    return this.withScanOptions({ caseSensitive });
  }

  /** Return the configured row stream. */
  rows(): RowStream<TOutput> {
    return this.executor.rows<TOutput>(this.settings);
  }

  /** Return batches of row objects. */
  rowBatches(): RowBatchStream<TOutput> {
    return this.executor.rowBatches<TOutput>(this.settings);
  }

  /** Return batches organized by column. */
  columns(): AsyncGenerator<ColumnBatch, void, unknown> {
    return this.executor.columns(this.settings);
  }

  private rowIterator(): RowStream<TOutput> {
    return (this.iterator ??= this.rows());
  }

  protected withScanOptions(
    options: Partial<ColumnScanOptions<TRow>>,
    selection?: 'snapshot' | 'ref' | 'asOf',
  ): TableScan<TRow, Options, TOutput, Executor>;
  protected withScanOptions<TNextOutput extends object>(
    options: Partial<ColumnScanOptions<TRow>>,
    selection?: 'snapshot' | 'ref' | 'asOf',
  ): TableScan<TRow, Options, TNextOutput, Executor>;
  protected withScanOptions<TNextOutput extends object = TOutput>(
    options: Partial<ColumnScanOptions<TRow>>,
    selection?: 'snapshot' | 'ref' | 'asOf',
  ): TableScan<TRow, Options, TNextOutput, Executor> {
    return this.copy<TNextOutput>(this.nextOptions(options, selection));
  }

  async next(
    ...args: [] | [unknown]
  ): Promise<IteratorResult<TOutput, unknown>> {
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

  async return(
    ...args: [] | [unknown]
  ): Promise<IteratorResult<TOutput, unknown>> {
    const result = await this.rowIterator().return(args[0]);
    this.iteratorFinished = result.done === true;
    return result;
  }

  async throw(error?: unknown): Promise<IteratorResult<TOutput, unknown>> {
    try {
      const result = await this.rowIterator().throw(error);
      this.iteratorFinished = result.done === true;
      return result;
    } catch (thrown) {
      this.iteratorFinished = true;
      throw thrown;
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<TOutput, unknown, unknown> {
    if (this.iteratorFinished) {
      this.iterator = undefined;
      this.iteratorFinished = false;
    }
    return this;
  }

  /** Plan data and delete files for an Iceberg table scan. */
  planFiles(
    this: TableScan<
      TRow,
      Options,
      TOutput,
      PlannedTableScanExecutor<TRow, Options>
    >,
  ): Promise<FileScanTask[]> {
    return this.executor.planFiles(this.settings);
  }

  /** Plan files and group them by estimated read cost. */
  planTasks(
    this: TableScan<
      TRow,
      Options,
      TOutput,
      PlannedTableScanExecutor<TRow, Options>
    >,
  ): Promise<FileScanTask[][]> {
    return this.executor.planTasks(this.settings);
  }
}

/** A table scan builder that also exposes file planning. */
export class IcebergTableScan<
  TRow extends object = Row,
  Options extends ColumnScanOptions<TRow> = ColumnScanOptions<TRow>,
  TOutput extends object = TRow,
> extends TableScan<
  TRow,
  Options,
  TOutput,
  PlannedTableScanExecutor<TRow, Options>
> {
  constructor(
    plannedExecutor: PlannedTableScanExecutor<TRow, Options>,
    options: Options,
  ) {
    super(
      plannedExecutor,
      options,
      <TNextOutput extends object>(nextOptions: Options) =>
        new IcebergTableScan<TRow, Options, TNextOutput>(
          plannedExecutor,
          nextOptions,
        ),
    );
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
    assertScanPredicateDepth(copy.where);
    Object.assign(copy, { where: structuredClone(copy.where) });
  }
  return copy;
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) &&
    value.every((item: unknown) => typeof item === 'string');
}
