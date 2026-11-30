import type { ArrowBatch } from 'iceberg-typescript/arrow';
import type { IcebergTable, Schema } from 'iceberg-typescript';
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
