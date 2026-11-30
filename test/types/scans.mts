import type { ArrowBatch } from 'iceberg-typescript/arrow';
import { defineSchema, optional, required } from 'iceberg-typescript';
import type {
  IcebergTable, Row, Schema, SchemaRow,
} from 'iceberg-typescript';
import type { RangeFile } from 'iceberg-typescript/storage';
import { decodeAvro, decodeAvroFile } from 'iceberg-typescript/avro';
import { decodeOrcFile } from 'iceberg-typescript/orc';
import { decodeParquetFile } from 'iceberg-typescript/parquet';
import { openPuffin } from 'iceberg-typescript/puffin';

type Expect<T extends true> = T;
type IsUnknown<T> = 0 extends 1 & T ? false : unknown extends T ? true : false;

type ScanResult = Awaited<ReturnType<ReturnType<IcebergTable['scan']>['next']>>;
export type ScanCompletionIsUnknown = Expect<
  IsUnknown<Extract<ScanResult, { done: true }>['value']>
>;

type TypedRow = { id: number; name?: string | null };
declare const typedTable: IcebergTable;

export function typedScanFilters() {
  return [
    typedTable.scan<TypedRow>({ filter: (row) => row.id > 0 }),
    typedTable.scanRowBatches<TypedRow>({ filter: (row) => row.id > 0 }),
  ];
}

export function typedScanOutputs() {
  const scan = typedTable.scan<TypedRow>({
    filter: (row) => row.id > 0,
  }).select(['id']);
  const iterable: AsyncIterable<Row, unknown, unknown> = scan;
  const next: Promise<IteratorResult<Row, unknown>> = scan.next();
  const rows: AsyncGenerator<Row, unknown, unknown> = scan.rows();
  const batches: AsyncGenerator<Row[], void, unknown> =
    scan.rowBatches();
  const directBatches: AsyncGenerator<Row[], void, unknown> =
    typedTable.scanRowBatches<TypedRow>();
  const appends: AsyncGenerator<Row, unknown, unknown> =
    typedTable.scanAppends<TypedRow>();
  // @ts-expect-error The filter type does not infer the returned row shape.
  const typedRows: AsyncGenerator<TypedRow, unknown, unknown> = scan.rows();
  return [iterable, next, rows, batches, directBatches, appends, typedRows];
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
  const rows: AsyncGenerator<Row, unknown, unknown> = scan.rows();
  // @ts-expect-error Scan outputs stay generic after projection.
  const typedRows: AsyncGenerator<EventRow, unknown, unknown> = scan.rows();
  return [rows, typedRows];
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
