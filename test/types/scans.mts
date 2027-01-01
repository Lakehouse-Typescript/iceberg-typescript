import type { ArrowBatch } from 'iceberg-typescript/arrow';
import {
  bindTable, defineSchema, isIcebergReadLimitError, optional, required,
  validateReadLimits,
} from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import type {
  Catalog, DeepReadonly, IcebergTable, MapValue, Row, Schema, SchemaRow,
  ReadLimits, TableIdentifier,
} from 'iceberg-typescript';
import type {
  ColumnBatch,
  ScanExecutionMetricsReporter,
} from 'iceberg-typescript/scan';
import type { RangeFile } from 'iceberg-typescript/storage';
import { decodeAvro, decodeAvroFile } from 'iceberg-typescript/avro';
import { decodeOrcFile } from 'iceberg-typescript/orc';
import { decodeParquetFile } from 'iceberg-typescript/parquet';
import { openPuffin } from 'iceberg-typescript/puffin';

type Expect<T extends true> = T;
type OutputRow<T> = T extends AsyncIterable<
  infer TOutput extends object, unknown, unknown
> ? TOutput : never;
type IsUnknown<T> = 0 extends 1 & T ? false : unknown extends T ? true : false;

type ScanResult = Awaited<ReturnType<ReturnType<IcebergTable['scan']>['next']>>;
export type ScanCompletionIsUnknown = Expect<
  IsUnknown<Extract<ScanResult, { done: true }>['value']>
>;

type TypedRow = { id: number; name?: string | null };
const typedSchema = defineSchema([
  required('id', 'int'), optional('name', 'string'),
]);
declare const typedTable: IcebergTable;
declare const readOnlySchema: DeepReadonly<Schema>;

export function executionScanMetrics() {
  const reporter: ScanExecutionMetricsReporter = (report) => {
    const bytes: bigint = report.storageReadBytes;
    const tasks: number = report.dataFileTasksStarted;
    const termination: string = report.termination;
    void [bytes, tasks, termination];
  };
  return typedTable.scan({ executionMetricsReporter: reporter });
}

export function createLocalTableFromReadOnlySchema(location: string) {
  return LocalTable.create(location, readOnlySchema);
}

export async function catalogColumnBatches(
  catalog: Catalog,
  id: TableIdentifier,
): Promise<AsyncIterable<ColumnBatch, unknown, unknown>> {
  const table = await catalog.loadTable(id);
  return table.scanColumns({ columns: ['id'], signal: undefined });
}

export function typedScanFilters() {
  const table = bindTable(typedTable, typedSchema);
  return [
    table.scan({ filter: (row) => row.id > 0 }),
    table.scan({ filter: (row) => row.id > 0 }).rowBatches(),
  ];
}

export async function typedScanOutputs() {
  const table = bindTable(typedTable, typedSchema);
  const scan = table.scan({
    filter: (row) => row.id > 0,
  }).select(['id']).filter((row) => row.name !== null);
  const iterable: AsyncIterable<{ id: number }, unknown, unknown> = scan;
  const next: Promise<IteratorResult<{ id: number }, unknown>> = scan.next();
  const rows: AsyncGenerator<{ id: number }, unknown, unknown> = scan.rows();
  const batches: AsyncGenerator<{ id: number }[], void, unknown> =
    scan.rowBatches();
  const fullRows: AsyncGenerator<TypedRow, unknown, unknown> =
    table.scan().rows();
  const directBatches: AsyncGenerator<TypedRow[], void, unknown> =
    table.scan().rowBatches();
  const appends: AsyncGenerator<Row, unknown, unknown> =
    typedTable.scanAppends();
  type Projected = OutputRow<typeof scan>;
  const projectionOnlyHasId: Expect<
    'id' extends keyof Projected ? true : false
  > = true;
  const projectionOmitsName: Expect<
    'name' extends keyof Projected ? false : true
  > = true;
  return [
    iterable, next, rows, batches, fullRows, directBatches, appends,
    projectionOnlyHasId, projectionOmitsName,
  ];
}

const eventSchema = defineSchema([
  required('id', 'long'),
  optional('message', 'string'),
]);
export type EventRow = SchemaRow<typeof eventSchema>;

export function schemaDerivedScanTypes() {
  const scan = bindTable(typedTable, eventSchema).scan({
    filter: (row) => row.id >= 10n,
  }).select(['id', 'message']);
  const projectedEvent = {
    id: 10n,
    message: 'hello',
  } satisfies { id: bigint; message?: string | null };
  const rows: AsyncGenerator<
    { id: bigint; message?: string | null },
    unknown,
    unknown
  > = scan.rows();
  const batches: AsyncGenerator<
    { id: bigint; message?: string | null }[],
    void,
    unknown
  > = scan.rowBatches();
  const planned = scan.where({ op: 'gte', column: 'id', value: 10n })
    .planFiles();
  return [rows, batches, planned, projectedEvent];
}

const nestedSchema = defineSchema([
  required('id', 'int'),
  optional('profile', { type: 'struct', fields: [
    required('name', 'string'), required('city', 'string'),
    required('zip', 'int'),
  ] }),
  required('scores', { type: 'list', elementRequired: true, element: {
    type: 'struct', fields: [
      required('label', 'string'), required('value', 'int'),
    ],
  } }),
  required('attributes', { type: 'map', key: 'string', valueRequired: true,
    value: { type: 'struct', fields: [
      required('enabled', 'boolean'), required('note', 'string'),
    ] },
  }),
  required('source.name', 'string'),
]);

export function projectedScanTypes() {
  const table = bindTable(typedTable, nestedSchema);
  const nested = table.scan().select(['profile.city'])
    .withReadLimits({ inFlightReadBytes: 4096 })
    .withReadLimits({ parquetPageValues: 100 });
  void nested.planFiles();
  // @ts-expect-error Row limits belong to limit().
  nested.withReadLimits({ limit: 1 });
  const nestedRows: AsyncGenerator<
    { profile?: { city: string } | null }, unknown, unknown
  > = nested.rows();
  const list = table.scan()
    .select(['scores.element.label']);
  const listRows: AsyncGenerator<
    { scores: { label: string }[] }, unknown, unknown
  > = list.rows();
  const map = table.scan()
    .select(['attributes.value.enabled']);
  const mapRows: AsyncGenerator<
    { attributes: MapValue<string, { enabled: boolean }> }, unknown, unknown
  > = map.rows();
  const dotted = table.scan().select(['source.name']);
  const dottedRows: AsyncGenerator<
    { 'source.name': string }, unknown, unknown
  > = dotted.rows();
  const changedSelection = table.scan()
    .withOptions({ columns: ['id'] });
  const changedRows: AsyncGenerator<
    { id: number }, unknown, unknown
  > = changedSelection.rows();
  return [nestedRows, listRows, mapRows, dottedRows, changedRows];
}

type ArrowRow = NonNullable<ReturnType<ArrowBatch['get']>>;
export type ArrowFieldIsUnknown = Expect<IsUnknown<ArrowRow['id']>>;

type ArrowColumn = ArrowBatch['columns'][number];
type ArrowChild = ArrowColumn['children'][number];
export type ArrowNestedStorageIsBytes = Expect<
  ArrowChild['buffers'][number] extends Uint8Array ? true : false
>;
export type ArrowNestedValueIsTyped = Expect<
  0 extends 1 & ReturnType<ArrowChild['get']> ? false : true
>;
export type ArrowNestedValueIsNullable = Expect<
  null extends ReturnType<ArrowChild['get']> ? true : false
>;

export function readBudget(input: unknown, error: unknown) {
  validateReadLimits(input);
  const bytes: number | undefined = input?.inFlightReadBytes;
  if (isIcebergReadLimitError(
    error, 'Parquet footer', 'Avro stored block size',
  )) {
    const code: 'DATA_SIZE_LIMIT' = error.icebergCode;
    const resource: 'Parquet footer' | 'Avro stored block size' =
      error.resource;
    const actual: number | bigint = error.actual;
    const name: keyof ReadLimits | undefined = error.limitName;
    return { code, resource, actual, bytes, name };
  }
  return typedTable.scan({ readLimits: input });
}

export function decodeRange(schema: Schema) {
  const source: RangeFile = {
    size: 10,
    async read(_offset, length) {
      return new Uint8Array(length);
    },
  };
  return [
    decodeAvroFile(source, schema, {
      readLimits: { avroDecodedBlockBytes: 2048, inFlightReadBytes: 4096 },
    }),
    decodeOrcFile(source, schema),
    decodeParquetFile(source, schema),
    openPuffin(source, { readLimits: { puffinFooterBytes: 4096 } }),
  ];
}

export function decodeAvroLimits(bytes: Uint8Array) {
  // @ts-expect-error Avro buffers use Avro block limits.
  decodeAvro(bytes, { readLimits: { orcDecodedStreamBytes: 1 } });
}
