import { IcebergError } from '../../errors.js';
import { maxParquetPageField } from '../format.js';
import type {
  ColumnMetaData, Encoding, OffsetIndex, ParquetType,
} from '../types.js';
import type { ByteWriter } from './byte-writer.js';
import type { ColumnEncoding, DataPageType } from './column/encoding.js';
import { encodeColumnPage, prepareColumnEncoding } from './column/encoding.js';
import { pages, splitPageSpan } from './column/pages.js';
import type { PageSpan } from './column/pages.js';
import { ColumnStatistics } from './column/statistics.js';
import { writeDataPageV1 } from './data-page-v1.js';
import type { PageData } from './nested-values.js';
import { writeDataPageV2 } from './packed-page.js';
import { checkParquetPageLimit, ParquetPageLimitError } from './page-limits.js';
import type {
  ColumnEncoder, PageIndexes, WrittenColumnMetadata,
} from './types.js';

export type { DataPageType } from './column/encoding.js';

interface ColumnInput {
  writer: ByteWriter;
  column: ColumnEncoder;
  pageData: PageData;
}

function writeColumnPage(
  { writer, column, pageData }: ColumnInput,
  type: ParquetType,
  writePage: typeof writeDataPageV1,
  encoding: ColumnEncoding,
  stats: ColumnStatistics,
  span: PageSpan,
) {
  const { maxDefinitionLevel } = pageData;
  const { start, end } = span;
  checkParquetPageLimit(
    end - start, column.maxPageValues, 'value count', column.columnName,
  );
  const bounds = stats.beginPage();
  const nullCount = maxDefinitionLevel ? span.nullCount : 0;
  const page = encodeColumnPage(
    type, encoding, span, nullCount, bounds, column,
  );
  const { pageEncoding, prepared } = page;
  const uncompressed = writePage({
    writer,
    column,
    type,
    encoding: pageEncoding,
    prepared,
    pageData,
    values: prepared ? [] : encoding.encoded.slice(start, end),
    span,
  });
  return { page, bounds, nullCount, uncompressed };
}

function writeColumnPages(
  columnInput: ColumnInput,
  type: ParquetType,
  rowLimit: number,
  pageType: DataPageType,
  encoding: ColumnEncoding,
  stats: ColumnStatistics,
) {
  const { writer, column, pageData } = columnInput;
  const { repetitionLevels, maxDefinitionLevel } = pageData;
  const { input, indexes, encoded, preparedUtf8 } = encoding;
  const offsetIndex: OffsetIndex = { page_locations: [] };
  const encodings = new Map<Encoding, number>();
  const writePage =
    pageType === 'DATA_PAGE' ? writeDataPageV1 : writeDataPageV2;
  const values = indexes ? input : encoded;
  const physicalType = indexes ? 'INT32' : type;
  const width = column.element.type_length;
  const lengths = preparedUtf8?.lengths;
  const allPresent = maxDefinitionLevel === 0 ||
    (maxDefinitionLevel === 1 && !pageData.definitionLevels.length);
  const pending: PageSpan[] = [];
  let uncompressed = encoding.uncompressed;
  for (const initial of pages(
    values, physicalType, width, repetitionLevels,
    Math.min(column.pageSize, column.maxDecodedPageBytes),
    Math.min(rowLimit, column.maxPageValues), lengths, allPresent,
  )) {
    for (let span: PageSpan | undefined = initial; span; span = pending.pop()) {
      const offset = writer.position;
      let result: ReturnType<typeof writeColumnPage>;
      try {
        result = writeColumnPage(
          columnInput, type, writePage, encoding, stats, span,
        );
      } catch (error) {
        if (!(error instanceof ParquetPageLimitError)) {
          throw error;
        }
        const halves = splitPageSpan(
          span, values, physicalType, width, repetitionLevels, lengths,
        );
        if (!halves) {
          throw error;
        }
        const [left, right] = halves;
        pending.push(right, left);
        continue;
      }
      uncompressed += result.uncompressed;
      const { page, bounds, nullCount } = result;
      const { pageEncoding } = page;
      encodings.set(pageEncoding, (encodings.get(pageEncoding) ?? 0) + 1);
      offsetIndex.page_locations.push({
        offset: BigInt(offset),
        compressed_page_size: writer.position - offset,
        first_row_index: BigInt(span.firstRow),
      });
      if (bounds) {
        stats.recordPage(
          bounds, span, page, nullCount, offsetIndex.page_locations.length,
        );
      }
    }
  }
  return { encodings, uncompressed, offsetIndex };
}

function encodingMetadata(
  dataPages: ReadonlyMap<Encoding, number>,
  dictionary: boolean,
  pageType: DataPageType,
  levels: number,
  encoding: Encoding,
) {
  const encodings: Encoding[] = dictionary
    ? ['PLAIN', ...dataPages.keys()]
    : [...dataPages.keys()];
  if (pageType === 'DATA_PAGE' && levels && encoding !== 'RLE') {
    encodings.push('RLE');
  }
  const encodingStats: NonNullable<ColumnMetaData['encoding_stats']> = [];
  if (dictionary) {
    encodingStats.push({
      page_type: 'DICTIONARY_PAGE',
      encoding: 'PLAIN',
      count: 1,
    });
  }
  for (const [encoding, count] of dataPages) {
    encodingStats.push({ page_type: pageType, encoding, count });
  }
  return { encodings, encoding_stats: encodingStats };
}

export function writeParquetColumn(
  input: ColumnInput,
  rowLimit: number,
  pageType: DataPageType,
  byteStreamSplit: boolean,
): PageIndexes {
  const { writer, column, pageData } = input;
  const { type } = column.element;
  if (!type) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      `Missing Parquet physical type for ${column.columnName}`,
    );
  }
  const startOffset = BigInt(writer.position);
  const encoding = prepareColumnEncoding(
    writer, column, pageData, type, pageType, byteStreamSplit,
  );
  const dataOffset = BigInt(writer.position);
  const stats = new ColumnStatistics(column, type, pageData.values, encoding);
  const pages = writeColumnPages(
    input, type, rowLimit, pageType, encoding, stats,
  );
  const index = stats.columnIndex();
  const dictionary = encoding.physicalDictionary !== undefined;
  const metadata: WrittenColumnMetadata = {
    type,
    codec: column.codec,
    num_values: BigInt(pageData.values.length),
    path_in_schema: column.schemaPath.slice(1).map((field) => field.name),
    ...encodingMetadata(
      pages.encodings, dictionary, pageType, pageData.maxDefinitionLevel,
      encoding.encoding,
    ),
    total_uncompressed_size: BigInt(pages.uncompressed),
    total_compressed_size: BigInt(writer.position) - startOffset,
    data_page_offset: dataOffset,
    ...(dictionary && { dictionary_page_offset: startOffset }),
    ...(column.stats && { statistics: stats.statistics() }),
  };
  return {
    chunk: { meta_data: metadata, file_offset: startOffset },
    ...(pages.offsetIndex.page_locations.length > 1 &&
      pages.offsetIndex.page_locations.every(
        (page) => page.compressed_page_size <= maxParquetPageField,
      ) && {
      offsetIndex: pages.offsetIndex,
      ...(index && { columnIndex: index }),
    }),
  };
}
