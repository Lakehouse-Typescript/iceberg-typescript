import type { ArrowBatch } from 'iceberg-typescript/arrow';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import type {
  Catalog, DeepReadonly, IcebergTable, Row, Schema, SchemaRow,
  TableIdentifier,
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
  return [
    typedTable.scan<TypedRow>({ filter: (row) => row.id > 0 }),
    typedTable.scanRowBatches<TypedRow>({ filter: (row) => row.id > 0 }),
  ];
}

export async function typedScanOutputs() {
  const scan = typedTable.scan<TypedRow>({
    filter: (row) => row.id > 0,
  }).select(['id']).filter((row) => row.name !== null);
  const iterable: AsyncIterable<{ id: number }, unknown, unknown> = scan;
  const next: Promise<IteratorResult<{ id: number }, unknown>> = scan.next();
  const rows: AsyncGenerator<{ id: number }, unknown, unknown> = scan.rows();
  const batches: AsyncGenerator<{ id: number }[], void, unknown> =
    scan.rowBatches();
  const fullRows: AsyncGenerator<TypedRow, unknown, unknown> =
    typedTable.scan<TypedRow>().rows();
  const directBatches: AsyncGenerator<TypedRow[], void, unknown> =
    typedTable.scanRowBatches<TypedRow>();
  const appends: AsyncGenerator<Row, unknown, unknown> =
    typedTable.scanAppends<TypedRow>();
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
type EventRow = SchemaRow<typeof eventSchema>;

export function schemaDerivedScanTypes() {
  const scan = typedTable.scan<EventRow>({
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

type NestedRow = {
  id: number;
  profile?: { name: string; city: string; zip: number };
  scores: { label: string; value: number }[];
  attributes: Map<string, { enabled: boolean; note: string }>;
  'source.name': string;
};

export function projectedScanTypes() {
  const table = typedTable;
  const nested = table.scan<NestedRow>().select(['profile.city']);
  const nestedRows: AsyncGenerator<
    { profile?: { city: string } }, unknown, unknown
  > = nested.rows();
  const list = table.scan<NestedRow>()
    .select(['scores.element.label']);
  const listRows: AsyncGenerator<
    { scores: { label: string }[] }, unknown, unknown
  > = list.rows();
  const map = table.scan<NestedRow>()
    .select(['attributes.value.enabled']);
  const mapRows: AsyncGenerator<
    { attributes: Map<string, { enabled: boolean }> }, unknown, unknown
  > = map.rows();
  const dotted = table.scan<NestedRow>().select(['source.name']);
  const dottedRows: AsyncGenerator<
    { 'source.name': string }, unknown, unknown
  > = dotted.rows();
  const changedSelection = table.scan<NestedRow>()
    .withOptions({ columns: ['id'] });
  const changedRows: AsyncGenerator<
    { id: number }, unknown, unknown
  > = changedSelection.rows();
  return [nestedRows, listRows, mapRows, dottedRows, changedRows];
}

type ArrowRow = NonNullable<ReturnType<ArrowBatch['get']>>;
export type ArrowFieldIsUnknown = Expect<IsUnknown<ArrowRow['id']>>;

type ArrowFieldType = ArrowBatch['schema']['fields'][number]['type'];
type NestedArrowFieldType = ArrowFieldType['children'][number]['type'];
export type ArrowNestedValueIsUnknown = Expect<
  IsUnknown<NestedArrowFieldType['TValue']>
>;
export type ArrowNestedStorageIsUnknown = Expect<
  IsUnknown<NestedArrowFieldType['TArray']>
>;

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
