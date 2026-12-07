import type { Field, Schema } from '../../../metadata/index.js';
import type { RowBatch } from '../../../rows/batches.js';
import type { Row } from '../../../rows/index.js';
import { wideRowFactory } from '../../../rows/wide-row-factory.js';
import { parquetSchema } from '../../schema.js';
import type {
  ColumnData, FileMetaData, SchemaTree,
} from '../../types.js';
import { smallFlatRanges } from './flat-ranges.js';
import { parquetBinaryPagesAppender } from '../pages/binary.js';
import { decodeFlatParquetRun } from '../pages/index.js';
import { parquetRecordReader } from '../projection/rows.js';
import { parquetCompressors } from '../values/index.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../../units/bytes.js';

function isFlatMemoryCandidate(
  byteLength: number, count: number, fields: readonly Field[],
): boolean {
  return count > 0 && (
    (byteLength <= 64 * bytesPerKibibyte && count <= 512) ||
    (fields.length === 1 && fields[0]?.type === 'binary' &&
      byteLength <= 16 * bytesPerMebibyte && count <= 65_536)
  );
}

export function readSmallFlatParquet(
  bytes: Uint8Array, metadata: FileMetaData, schema: Schema,
): RowBatch | undefined {
  const { fields } = schema;
  const [group] = metadata.row_groups;
  const root = metadata.schema[0];
  const count = Number(metadata.num_rows);
  if (
    !isFlatMemoryCandidate(bytes.byteLength, count, fields) ||
    metadata.row_groups.length !== 1 || group?.num_rows !== metadata.num_rows ||
    fields.length === 0 || fields.length > 16 ||
    metadata.schema.length !== fields.length + 1 ||
    root?.num_children !== fields.length ||
    group.columns.length !== fields.length
  ) {
    return;
  }
  const names = fields.map(({ name }) => name);
  if (new Set(names).size !== names.length ||
    new Set(fields.map(({ id }) => id)).size !== fields.length) {
    return;
  }
  const ranges = smallFlatRanges(
    metadata.schema.slice(1), fields, group, count, bytes.length,
  );
  if (!ranges) {
    return;
  }
  const pages: ColumnData[] = [];
  decodeFlatParquetRun(bytes, 0, ranges, parquetCompressors, false,
    (page) => { pages.push(page); }, undefined, true);
  const name = names[0];
  if (name !== undefined && fields.length === 1 &&
    fields[0]?.type === 'binary') {
    const append = parquetBinaryPagesAppender(name, pages, 0, 0, count);
    if (append) {
      const rows: Row[] = [];
      append(rows, Infinity);
      return rows;
    }
  }
  const make = wideRowFactory(names, 'columns');
  if (make && pages.length === names.length && pages.every((page, index) =>
    page.columnName === names[index] && page.rowStart === 0 &&
    page.rowEnd === count)) {
    const values = pages.map((page) => page.columnData);
    const rows = new Array<Row>(count);
    for (let row = 0; row < count; row++) {
      rows[row] = make(values, row);
    }
    return rows;
  }
  const chunks = new Map<string, ColumnData[]>();
  for (const page of pages) {
    const columnPages = chunks.get(page.columnName);
    if (columnPages) {
      columnPages.push(page);
    } else {
      chunks.set(page.columnName, [page]);
    }
  }
  const project = parquetRecordReader(parquetSchema(metadata), fields, {
    aliases: new Map<SchemaTree, string>(),
  });
  return project.fromChunks(chunks, 0, count);
}
