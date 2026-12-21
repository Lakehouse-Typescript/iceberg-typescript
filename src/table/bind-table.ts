import type { CatalogScan, CatalogScanOptions } from '../catalog/api.js';
import type { CatalogOperationOptions } from '../catalog/types.js';
import { IcebergError } from '../errors.js';
import type { DeepReadonly, SchemaInput, SnapshotSelection, TableMetadata }
  from '../metadata/index.js';
import { assertDefinedSchema, type FieldDefinition, type SchemaWithRow }
  from '../metadata/schema/define-schema.js';
import { assertSchemaFields, bindSchemaFields }
  from '../metadata/schema/binding.js';
import { isRecord } from '../metadata/schema/values.js';
import { schemaFor, selectSnapshot } from '../metadata/index.js';
import { IcebergTableScan, TableScan, type ScanOutputForOptions,
  type TableScanExecutor }
  from '../scan/builder.js';
import type { ScanColumnReference, SchemaColumnReference, SchemaPredicate }
  from '../scan/column-types.js';
import type { FileScanTask, PlanOptions } from '../scan/planning/index.js';
import type { PlanTasksOptions } from '../scan/planning/task-groups.js';
import { scanSchema } from '../scan/planning/scan-schema.js';
import type { ColumnBatch } from '../scan/output/index.js';
import type { RowBatchStream, RowStream } from '../rows/index.js';
import type { AppendOptions, Rows } from '../write/index.js';

/** The operations needed to bind a table to a schema. */
export interface BindableTable {
  readonly schema: SchemaInput;
  readonly metadata: DeepReadonly<TableMetadata>;
  scan(options?: CatalogScanOptions): Pick<CatalogScan, 'rows' | 'rowBatches'>;
  scanColumns(
    options?: CatalogScanOptions,
  ): AsyncIterable<ColumnBatch, unknown, unknown>;
  planFiles?(options?: PlanOptions): Promise<FileScanTask[]>;
  planTasks?(options?: PlanTasksOptions): Promise<FileScanTask[][]>;
  /** Implementations must honor expectedSchema when committing. */
  append?(rows: Rows, options?: AppendOptions): Promise<BindableTable>;
  refresh?(options?: CatalogOperationOptions): Promise<BindableTable>;
}

interface PlannableTable {
  planFiles(options?: PlanOptions): Promise<FileScanTask[]>;
  planTasks(options?: PlanTasksOptions): Promise<FileScanTask[][]>;
}

/** Scan options with a filter checked against the bound row. */
export type BoundScanOptions<
  TRow extends object,
  Fields extends readonly FieldDefinition[] = readonly FieldDefinition[],
> =
  Omit<CatalogScanOptions<TRow>,
    'filter' | 'columns' | 'where' | 'statsFields'> & {
    columns?: readonly ScanColumnReference<Fields>[];
    where?: SchemaPredicate<Fields> | undefined;
    statsFields?: readonly SchemaColumnReference<Fields, true>[];
    filter?: (row: TRow) => boolean;
  };

type BoundScan<
  TTable, TRow extends object, Fields extends readonly FieldDefinition[],
  TOutput extends object,
> =
  TTable extends PlannableTable
    ? IcebergTableScan<TRow, BoundScanOptions<TRow, Fields>, TOutput>
    : TableScan<TRow, BoundScanOptions<TRow, Fields>, TOutput>;

export interface BoundTableReader<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[] = readonly FieldDefinition[],
> {
  /** The underlying table handle for advanced operations. */
  readonly table: TTable;
  scan<const Options extends BoundScanOptions<TRow, Fields> = {}>(
    options?: Options & BoundScanOptions<TRow, Fields>,
  ): BoundScan<
    TTable, TRow, Fields,
    ScanOutputForOptions<TRow, TRow, Options>
  >;
}

type BoundWrites<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[],
> =
  TTable extends {
    append(rows: Rows, options?: AppendOptions):
      Promise<infer Next extends BindableTable>;
  } ? {
      append(
        rows: Iterable<TRow, unknown, unknown> |
          AsyncIterable<TRow, unknown, unknown>,
        options?: Omit<AppendOptions, 'expectedSchema'>,
      ): Promise<BoundTable<Next, TRow, Fields>>;
    } : object;

type BoundRefresh<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[],
> =
  TTable extends {
    refresh(options?: CatalogOperationOptions):
      Promise<infer Next extends BindableTable>;
  } ? {
      refresh(options?: CatalogOperationOptions):
        Promise<BoundTable<Next, TRow, Fields>>;
    }
    : object;

/** A bound table exposes operations supported by its handle. */
export type BoundTable<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[] = readonly FieldDefinition[],
> = BoundTableReader<TTable, TRow, Fields> & BoundWrites<TTable, TRow, Fields> &
  BoundRefresh<TTable, TRow, Fields>;

interface Binding {
  readonly schema: SchemaInput;
  readonly uuid: string | undefined;
  readonly location: string;
}

function assertIdentity(table: BindableTable, binding: Binding): void {
  const metadata = table.metadata;
  if (binding.uuid !== undefined
    ? metadata['table-uuid'] !== binding.uuid
    : metadata.location !== binding.location) {
    throw new IcebergError('INVALID_OPERATION', 'The bound table was replaced');
  }
}

function assertScanSchema(
  table: BindableTable,
  binding: Binding,
  options: SnapshotSelection & { useSnapshotSchema?: boolean },
): void {
  assertIdentity(table, binding);
  const snapshot = selectSnapshot(table.metadata, options);
  const schema = snapshot
    ? scanSchema(table.metadata, snapshot, options)
    : schemaFor(table.metadata);
  assertSchemaFields(binding.schema, schema);
}

// The scan schema has been checked against the binding before decoding rows.
function isBoundRow<TRow extends object>(value: unknown): value is TRow {
  return isRecord(value);
}

function scanOptions<TRow extends object>(
  options: BoundScanOptions<TRow>,
): CatalogScanOptions {
  const { filter, ...settings } = options;
  return filter
    ? { ...settings, filter: (row) => isBoundRow<TRow>(row) && filter(row) }
    : settings;
}

// The decoder uses the checked schema and the scan applies its projection.
function boundRows<TRow extends object>(rows: RowStream): RowStream<TRow>;
function boundRows(rows: RowStream): RowStream<object> {
  return rows;
}

function boundBatches<TRow extends object>(
  rows: RowBatchStream,
): RowBatchStream<TRow>;
function boundBatches(rows: RowBatchStream): RowBatchStream<object> {
  return rows;
}

function boundTable<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[],
>(
  table: TTable,
  binding: Binding,
): BoundTable<TTable, TRow, Fields>;
function boundTable<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[],
>(
  table: TTable,
  binding: Binding,
): object {
  const executor: TableScanExecutor<TRow, BoundScanOptions<TRow, Fields>> = {
    async *rows<TOutput extends object>(
      options: BoundScanOptions<TRow, Fields>,
    ): RowStream<TOutput> {
      assertScanSchema(table, binding, options);
      return yield* boundRows<TOutput>(table.scan(scanOptions(options)).rows());
    },
    async *rowBatches<TOutput extends object>(
      options: BoundScanOptions<TRow, Fields>,
    ): RowBatchStream<TOutput> {
      assertScanSchema(table, binding, options);
      const batches = table.scan(scanOptions(options)).rowBatches();
      yield* boundBatches<TOutput>(batches);
    },
    async *columns(options: BoundScanOptions<TRow, Fields>):
      AsyncGenerator<ColumnBatch, void, unknown> {
      assertScanSchema(table, binding, options);
      yield* table.scanColumns(scanOptions(options));
    },
  };
  const { planFiles, planTasks, append, refresh } = table;
  const result = {
    table,
    scan: (options: BoundScanOptions<TRow, Fields> = {}) => {
      if (planFiles && planTasks) {
        return new IcebergTableScan<TRow, BoundScanOptions<TRow, Fields>>({
          ...executor,
          planFiles: (settings) => {
            assertScanSchema(table, binding, settings);
            return planFiles.call(table, settings);
          },
          planTasks: (settings) => {
            assertScanSchema(table, binding, settings);
            return planTasks.call(table, settings);
          },
        }, options);
      }
      return new TableScan<TRow, BoundScanOptions<TRow, Fields>>(
        executor, options,
      );
    },
    ...(append && {
      append: async (rows: Rows, options: AppendOptions = {}) => {
        assertIdentity(table, binding);
        const next = await append.call(table, rows, {
          ...options, expectedSchema: binding.schema,
        });
        // Validate the returned schema on its next use after publication.
        return boundTable<BindableTable, TRow, Fields>(next, binding);
      },
    }),
    ...(refresh && {
      refresh: async (options?: CatalogOperationOptions) => {
        const next = await refresh.call(table, options);
        assertIdentity(next, binding);
        assertSchemaFields(binding.schema, next.schema);
        return boundTable<BindableTable, TRow, Fields>(next, binding);
      },
    }),
  };
  return result;
}

/** Bind typed operations to a schema created by defineSchema. */
export function bindTable<
  TTable extends BindableTable, TRow extends object,
  Fields extends readonly FieldDefinition[] = readonly FieldDefinition[],
>(
  table: TTable,
  schema: SchemaWithRow<TRow, Fields>,
): BoundTable<TTable, TRow, Fields> {
  assertDefinedSchema(schema);
  const actual = schemaFor(table.metadata);
  const binding: Binding = {
    schema: bindSchemaFields(schema, actual, false),
    uuid: table.metadata['table-uuid'],
    location: table.metadata.location,
  };
  return boundTable<TTable, TRow, Fields>(table, binding);
}
