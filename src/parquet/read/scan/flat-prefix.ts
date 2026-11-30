import { getIcebergErrorCode, IcebergError } from '../../../errors.js';
import type { BufferRangeFile } from '../../../io/file-io.js';
import type { Schema } from '../../../metadata/index.js';
import { wideRowFactory } from '../../../rows/wide-row-factory.js';
import type { Row } from '../../../rows/index.js';
import { offsetIndex } from '../../page-index/reader.js';
import type { IndexRead } from '../../page-index/reader.js';
import type { PageLocation } from '../../page-index.js';
import { parquetChildById, parquetSchema } from '../../schema.js';
import { readCompactStruct } from '../../thrift.js';
import type { FileMetaData, ColumnMetaData, SchemaElement, RowGroup }
  from '../../types.js';
import { simpleParquetField } from './simple-field.js';
import { flatParquetColumnDecoder } from '../pages.js';
import { parquetCompressors } from '../values.js';
import { parquetFileRows } from './file-layout.js';

interface PrefixColumn {
  column: ColumnMetaData;
  element: SchemaElement;
  start: number;
  end: number;
  rows: number;
}

function prefetchedPageLocations(
  request: IndexRead<PageLocation[]> | undefined, tailOffset: number,
  tail: Buffer,
): PageLocation[] | undefined {
  if (!request) {
    return;
  }
  const [start, end] = request.range;
  if (start >= tailOffset && end - tailOffset <= tail.length) {
    const bytes = tail.subarray(start - tailOffset, end - tailOffset);
    const reader = {
      view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
      offset: 0,
    };
    const wire = readCompactStruct(reader);
    if (reader.offset === bytes.length) {
      return request.decode(wire);
    }
  }
}

function prefixColumns(
  file: BufferRangeFile, footerOffset: number, metadata: FileMetaData,
  group: RowGroup, schema: Schema, prefix: number,
  tailOffset: number, tail: Buffer,
): PrefixColumn[] | undefined {
  const tree = parquetSchema(metadata);
  if (tree.children.length !== metadata.schema.length - 1 ||
      group.columns.length !== tree.children.length ||
      !group.columns.every(({ meta_data: column }, index) =>
        column?.path_in_schema.length === 1 &&
        column.path_in_schema[0] === tree.children[index]?.element.name)) {
    return;
  }
  const source = {
    footerOffset,
    read: (start: number, end: number) => file.read(start, end - start),
  };
  const limit = Number(group.num_rows);
  const columns: PrefixColumn[] = [];
  for (const field of schema.fields) {
    const node = parquetChildById(tree, field.id);
    if (!node || node.element.name !== field.name ||
      !simpleParquetField(field, node.element) ||
      (field.required && node.element.repetition_type !== 'REQUIRED')) {
      return;
    }
    const ordinal = tree.children.indexOf(node);
    const chunk = group.columns[ordinal];
    const column = chunk?.meta_data;
    if (!chunk || !column || column.type !== node.element.type) {
      return;
    }
    const request = offsetIndex(source, chunk, ordinal, limit,
      BigInt(footerOffset));
    const pages = prefetchedPageLocations(request, tailOffset, tail);
    const first = pages?.[0];
    const rows = Number(pages?.[1]?.first_row_index ?? group.num_rows);
    if (!first || rows < prefix) {
      return;
    }
    columns.push({
      column,
      element: node.element,
      start: Number(column.dictionary_page_offset || first.offset),
      end: Number(first.offset) + first.compressed_page_size,
      rows,
    });
  }
  return columns;
}

export async function readFlatParquetPrefix(
  file: BufferRangeFile, footerOffset: number, metadata: FileMetaData,
  schema: Schema, prefix: number, signal: AbortSignal,
  tailOffset: number, tail: Buffer,
): Promise<Row[] | undefined> {
  const fields = schema.fields;
  if (!fields.length || fields.length > 8 || prefix > 8192) {
    return;
  }
  const groups = parquetFileRows(metadata).groups;
  const first = groups[0];
  if (!first || prefix >= first.length) {
    return;
  }
  const names = fields.map(({ name }) => name);
  if (new Set(names).size !== names.length) {
    return;
  }
  const make = wideRowFactory(names, 'columns');
  if (!make) {
    return;
  }
  try {
    const plan = prefixColumns(file, footerOffset, metadata, first.group,
      schema, prefix, tailOffset, tail);
    if (!plan) {
      return;
    }
    const results = await Promise.allSettled(plan.map(async ({
      column, element, start, end, rows,
    }) => {
      const bytes = await file.read(start, end - start);
      if (bytes.byteLength !== end - start) {
        throw new IcebergError(
          'INVALID_RESPONSE', 'Unexpected Parquet byte count',
        );
      }
      const decode = flatParquetColumnDecoder(column, element,
        parquetCompressors);
      const pages = decode(bytes, start, 0, rows, true, prefix);
      const [page] = pages;
      if (pages.length === 1 && page && page.rowStart === 0 &&
        page.rowEnd >= prefix) {
        return page.columnData;
      }
    }));
    const columns = results.map((result) => {
      if (result.status === 'rejected') {
        throw result.reason;
      }
      return result.value;
    });
    if (columns.some((values) => values === undefined)) {
      return;
    }
    const rows = new Array<Row>(prefix);
    for (let row = 0; row < prefix; row++) {
      rows[row] = make(columns, row);
    }
    return rows;
  } catch (error) {
    signal.throwIfAborted();
    if (getIcebergErrorCode(error) === 'DATA_SIZE_LIMIT') {
      throw error;
    }
  }
}
