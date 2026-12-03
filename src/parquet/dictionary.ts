import {
  DictionaryPageHeaderField,
  PageHeaderField,
} from './thrift-fields.js';
import type { ParquetPageLimits } from './read/limits.js';
import { crc32 } from 'node:zlib';
import { parquetPageTypeId } from './format.js';
import type {
  ColumnMetaData, Compressors, DecodedArray, RowGroup,
} from './types.js';
import { readCompactStruct, wireStruct } from './thrift.js';
import type { BufferRangeFile } from '../io/files/file-io.js';
import {
  decompressParquetValues,
  readParquetPlain,
} from './read/values/index.js';
import { bytesPerKibibyte } from '../units/bytes.js';

export type ParquetDictionaryReader = (
  group: RowGroup,
  rowGroup: number,
  column: number,
) => Promise<Uint8Array | undefined>;
const pageLimit = 64 * bytesPerKibibyte;

function exclusivelyDictionary(column: ColumnMetaData): boolean {
  if (column.encoding_stats?.length) {
    let dataPages = false;
    for (const {
      page_type: pageType, encoding, count,
    } of column.encoding_stats) {
      if (pageType === 'DICTIONARY_PAGE' || pageType === 'INDEX_PAGE') {
        continue;
      }
      if (
        !Number.isSafeInteger(count) ||
        count < 1 ||
        (encoding !== 'RLE_DICTIONARY' && encoding !== 'PLAIN_DICTIONARY')
      ) {
        return false;
      }
      dataPages = true;
    }
    return dataPages;
  }
  // The legacy dictionary encoding also describes the dictionary page. Modern
  // PLAIN
  // can describe fallback data pages, so a mixed PLAIN/RLE_DICTIONARY list is
  // inconclusive.
  return (
    column.encodings.includes('PLAIN_DICTIONARY') &&
    column.encodings.every(
      (encoding) =>
        encoding === 'PLAIN_DICTIONARY' ||
        encoding === 'RLE' ||
        encoding === 'BIT_PACKED',
    )
  );
}

export async function readParquetDictionaryPage(
  file: BufferRangeFile,
  column: ColumnMetaData,
  footer: number,
  open?: (bytes: Buffer) => Buffer,
): Promise<Uint8Array | undefined> {
  const start = column.dictionary_page_offset;
  const end = column.data_page_offset;
  const size = column.total_compressed_size;
  if (
    typeof start !== 'bigint' ||
    start < 4n ||
    end <= start ||
    end >= start + size ||
    start + size > BigInt(footer) ||
    end - start > BigInt(pageLimit) ||
    !exclusivelyDictionary(column)
  ) {
    return;
  }
  const length = Number(end - start);
  const bytes = await file.read(Number(start), length);
  if (bytes.length !== length) {
    return;
  }
  return open ? open(bytes) : bytes;
}

export function decodeParquetDictionary(
  bytes: Uint8Array,
  column: ColumnMetaData,
  width: number | undefined,
  compressors: Compressors,
  pageLimits?: ParquetPageLimits,
): DecodedArray | undefined {
  const header = {
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    offset: 0,
  };
  const {
    [PageHeaderField.type]: type,
    [PageHeaderField.uncompressedPageSize]: size,
    [PageHeaderField.compressedPageSize]: compressed,
    [PageHeaderField.crc]: crc,
    [PageHeaderField.dictionaryPageHeader]: wire,
  } = readCompactStruct(header);
  const dictionary = wireStruct(wire);
  const count = dictionary?.[DictionaryPageHeaderField.numValues];
  if (
    type !== parquetPageTypeId.DICTIONARY_PAGE ||
    (dictionary?.[DictionaryPageHeaderField.encoding] !== 0 &&
      dictionary?.[DictionaryPageHeaderField.encoding] !== 2) ||
    typeof size !== 'number' ||
    !Number.isSafeInteger(size) ||
    size < 1 ||
    size > pageLimit ||
    typeof count !== 'number' ||
    !Number.isSafeInteger(count) ||
    count < 1 ||
    count > size ||
    BigInt(count) > column.num_values ||
    compressed !== bytes.length - header.offset ||
    (pageLimits &&
      (compressed > pageLimits.storedBytes ||
        size > pageLimits.decodedBytes ||
        count > pageLimits.values))
  ) {
    return;
  }
  const payload = bytes.subarray(header.offset);
  if (crc !== undefined && (crc32(payload) | 0) !== crc) {
    return;
  }
  const plain = decompressParquetValues(
    payload,
    size,
    column.codec,
    compressors,
  );
  if (!plain) {
    return;
  }
  return readParquetPlain(plain, column.type, count, width);
}
