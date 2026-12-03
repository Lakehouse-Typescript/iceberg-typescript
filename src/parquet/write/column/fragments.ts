import { configureParquetBlooms } from '../encoding/bloom.js';
import { ByteWriter } from '../pages/byte-writer.js';
import { parquetWriteCompression } from '../../compression.js';
import { ParquetWriter } from '../file-writer.js';
import { parquetSchema } from '../../schema.js';
import type { ParquetColumnData } from './nested-values.js';
import type { DecodedArray, SchemaElement } from '../../types.js';
import {
  parquetLeafGroupWriter,
  parquetWriteSizes,
  writeSinglePageOffsetIndexes,
} from '../size.js';
import { parquetFileLayout } from '../layout.js';
import type { PageIndexes, WrittenRowGroup } from '../types.js';

export interface ColumnFragment {
  bytes: Uint8Array<ArrayBuffer>;
  group: WrittenRowGroup;
  indexes: PageIndexes[];
}

export interface ColumnFragmentInput {
  schema: SchemaElement[];
  columns: { name: string; data: DecodedArray }[];
  count: number;
  properties: Readonly<Record<string, string>>;
}

export interface EncodedParquetPartition {
  bytes: Uint8Array<ArrayBuffer>;
  layout: ReturnType<typeof parquetFileLayout>;
}

export type ParquetWriteJob = ColumnFragmentInput & { fullFile?: true };
export type ParquetWriteResult = ColumnFragment | EncodedParquetPartition;

function encodeParquetColumnGroup({
  schema,
  columns,
  count,
  properties,
}: ColumnFragmentInput) {
  const compression = parquetWriteCompression(properties, false);
  const writer = new ParquetWriter({
    writer: new ByteWriter(),
    schema,
    ...compression.file,
  });
  const sizes = parquetWriteSizes(properties, false);
  const write = parquetLeafGroupWriter(
    writer,
    parquetSchema({ schema }),
    sizes,
    properties,
    new Set(),
    new Set(),
    compression.forColumn,
  );
  return { writer, sizes, group: write(columns, count) };
}

export function encodeColumnFragment(
  input: ColumnFragmentInput,
): ColumnFragment {
  const { writer, group } = encodeParquetColumnGroup(input);
  return {
    bytes: writer.writer.getBytes().subarray(4),
    group,
    indexes: writer.pendingIndexes,
  };
}

export function finishParquetFile(
  writer: ParquetWriter,
  columns: ParquetColumnData[],
  properties: Readonly<Record<string, string>>,
): void {
  configureParquetBlooms(writer, writer.schema, columns, properties);
  writeSinglePageOffsetIndexes(writer);
  writer.finish();
}

export function encodeParquetPartition(
  input: ColumnFragmentInput,
): EncodedParquetPartition | undefined {
  const { writer, sizes, group } = encodeParquetColumnGroup(input);
  const measured = sizes.trackUncompressed
    ? group.total_byte_size
    : group.total_compressed_size;
  if (measured === undefined || measured > sizes.rowGroupSize) {
    return;
  }
  finishParquetFile(writer, input.columns, input.properties);
  const layout = parquetFileLayout(
    {
      schema: writer.schema,
      row_groups: writer.rowGroups,
      num_rows: writer.rowCount,
    },
    true,
  );
  return { bytes: writer.writer.getBytes(), layout };
}

export function appendColumnFragments(
  writer: ParquetWriter,
  fragments: readonly ColumnFragment[],
  count: number,
  target: bigint,
  uncompressed: boolean,
): bigint | undefined {
  const bytes = fragments.reduce(
    (sum, fragment) => sum + BigInt(fragment.bytes.byteLength),
    0n,
  );
  const raw = fragments.reduce(
    (sum, fragment) => sum + fragment.group.total_byte_size,
    0n,
  );
  const measured = uncompressed ? raw : bytes;
  if (measured > target) {
    return;
  }
  const columns: WrittenRowGroup['columns'] = [];
  for (const { bytes, indexes, group } of fragments) {
    // Each fragment was written after its own four-byte Parquet header.
    const delta = BigInt(writer.writer.position) - 4n;
    writer.writer.appendBytes(bytes);
    for (const chunk of group.columns) {
      chunk.file_offset += delta;
      chunk.meta_data.data_page_offset += delta;
      if (chunk.meta_data.dictionary_page_offset !== undefined) {
        chunk.meta_data.dictionary_page_offset += delta;
      }
      columns.push(chunk);
    }
    for (const index of indexes) {
      for (const page of index.offsetIndex?.page_locations ?? []) {
        page.offset += delta;
      }
      writer.pendingIndexes.push(index);
    }
  }
  const rows = BigInt(count);
  writer.rowCount += rows;
  writer.rowGroups.push({
    columns,
    num_rows: rows,
    total_byte_size: raw,
    total_compressed_size: bytes,
  });
  return measured;
}
