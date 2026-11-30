import { encodePlainFixed } from '../../plain.js';
import type { DecodedArray, Encoding, ParquetType } from '../../types.js';
import { writeLengthPrefixedRle } from '../../hybrid-encoding.js';
import { ByteWriter } from '../byte-writer.js';
import { buildDictionary, encodeDictionaryPage } from '../dictionary.js';
import { encodeParquetAlp } from '../alp.js';
import type { PageData } from '../nested-values.js';
import type { ColumnEncoder } from '../types.js';
import { parquetPhysicalValues } from '../values.js';
import type { Bounds } from './bounds.js';
import {
  adaptiveDeltaPage, orderedInt32Delta, orderedInt64Delta, orderedInt64Page,
} from './delta.js';
import {
  constantIntegerColumn, encodeConstantDictionaryPage, writeDictionaryPage,
} from './dictionary.js';
import type { PageSpan } from './pages.js';
import { checkParquetPageLimit } from '../page-limits.js';
import {
  deltaAsciiPage, plainBinaryPage, plainUtf8Lengths, plainUtf8Page, utf8Values,
  type PlainUtf8,
} from './variable-width.js';

export type DataPageType = 'DATA_PAGE' | 'DATA_PAGE_V2';

function columnOptimizations(
  input: DecodedArray,
  type: ParquetType,
  column: ColumnEncoder,
  levels: number,
  pageType: DataPageType,
  byteStreamSplit: boolean,
) {
  const { element } = column;
  const orderedDeltaAllowed =
    pageType === 'DATA_PAGE_V2' &&
    !column.encoding &&
    !byteStreamSplit &&
    levels === 0;
  const orderedDelta = type === 'INT32' && orderedDeltaAllowed
    ? orderedInt32Delta(input)
    : undefined;
  const longDelta =
    type === 'INT64' && orderedDeltaAllowed &&
    !element.converted_type && !element.logical_type
      ? orderedInt64Delta(input)
      : undefined;
  const constant =
    type === 'INT32' && levels === 0 && !column.encoding &&
    (column.dictionarySize === undefined || column.dictionarySize >= 4)
      ? constantIntegerColumn(input)
      : undefined;
  return { orderedDelta, longDelta, constant };
}

type ColumnOptimizations = ReturnType<typeof columnOptimizations>;

function columnDictionary(
  input: DecodedArray,
  type: ParquetType,
  column: ColumnEncoder,
  required: boolean,
  { constant, orderedDelta, longDelta }: ColumnOptimizations,
) {
  if (constant !== undefined) {
    return { dictionary: [constant] };
  }
  if (
    column.encoding || orderedDelta !== undefined || longDelta !== undefined
  ) {
    return {};
  }
  return buildDictionary(
    input, type, column.element.type_length,
    Math.min(column.dictionarySize, column.maxDecodedPageBytes), required,
  );
}

function prepareDictionary(
  writer: ByteWriter,
  column: ColumnEncoder,
  input: DecodedArray,
  type: ParquetType,
  required: boolean,
  utf8: boolean,
  optimizations: ColumnOptimizations,
) {
  const { dictionary, indexes } = columnDictionary(
    input, type, column, required, optimizations,
  );
  if (!dictionary || dictionary.length > column.maxPageValues) {
    return {};
  }
  const physicalDictionary = utf8 ? utf8Values(dictionary) : dictionary;
  const dictionarySize = writeDictionaryPage(
    writer, column, physicalDictionary, type,
  );
  return dictionarySize === undefined
    ? {}
    : { physicalDictionary, indexes, dictionarySize };
}

function allDictionaryValuesPresent(
  { values, definitionLevels, maxDefinitionLevel }: PageData,
  type: ParquetType,
  column: ColumnEncoder,
): boolean {
  return maxDefinitionLevel === 0 || (
    maxDefinitionLevel === 1 && type === 'INT32' && !column.encoding &&
    column.schemaPath.length === 2 && values.length >= 2048 &&
    !definitionLevels.includes(0)
  );
}

export function prepareColumnEncoding(
  writer: ByteWriter,
  column: ColumnEncoder,
  page: PageData,
  type: ParquetType,
  pageType: DataPageType,
  byteStreamSplit: boolean,
) {
  const { element } = column;
  const { values, maxDefinitionLevel } = page;
  const input = parquetPhysicalValues(element, values);
  const utf8 = element.converted_type === 'UTF8';
  const optimizations = columnOptimizations(
    input, type, column, maxDefinitionLevel, pageType, byteStreamSplit,
  );
  const allPresent = allDictionaryValuesPresent(page, type, column);
  const { physicalDictionary, indexes, dictionarySize } = prepareDictionary(
    writer, column, input, type, allPresent, utf8, optimizations,
  );
  const decimal = element.converted_type === 'DECIMAL';
  let encoding: Encoding = column.encoding ??
    (type === 'BOOLEAN' && values.length > 16 ? 'RLE' : 'PLAIN');
  if (byteStreamSplit && column.encoding !== 'ALP') {
    encoding = 'BYTE_STREAM_SPLIT';
  }
  if (physicalDictionary) {
    encoding = 'RLE_DICTIONARY';
  }
  const utf8Input =
    utf8 && (encoding === 'PLAIN' || encoding === 'DELTA_BYTE_ARRAY')
      ? plainUtf8Lengths(input, maxDefinitionLevel !== 0)
      : undefined;
  const preparedUtf8 =
    encoding === 'PLAIN' || utf8Input?.ascii ? utf8Input : undefined;
  const plainBinary =
    type === 'BYTE_ARRAY' && encoding === 'PLAIN' && !utf8 && !decimal;
  const encoded =
    indexes ?? (utf8 && !preparedUtf8 ? utf8Values(input) : input);
  const adaptiveDelta =
    pageType === 'DATA_PAGE_V2' && encoding === 'PLAIN' && !column.encoding;
  return {
    ...optimizations, input, physicalDictionary, indexes, encoding,
    constant: physicalDictionary ? optimizations.constant : undefined,
    preparedUtf8, plainBinary, encoded, adaptiveDelta, decimal,
    uncompressed: dictionarySize ?? 0,
  };
}

export type ColumnEncoding = ReturnType<typeof prepareColumnEncoding>;

function plainPageBytes(
  type: ParquetType,
  { encoded, preparedUtf8, plainBinary, encoding }: ColumnEncoding,
  span: PageSpan,
  nullCount: number,
  bounds: Bounds | undefined,
  asciiDelta: PlainUtf8 | undefined,
  column: ColumnEncoder,
): Uint8Array | undefined {
  const { start, end } = span;
  if (asciiDelta) {
    const count = end - start - nullCount;
    return deltaAsciiPage(asciiDelta.values, start, end, count);
  }
  if (preparedUtf8 || plainBinary) {
    const size = span.byteSize + 4 * (end - start - nullCount);
    checkParquetPageLimit(
      size, column.maxDecodedPageBytes, 'decoded bytes', column.columnName,
    );
  }
  if (preparedUtf8) {
    return plainUtf8Page(preparedUtf8, span, bounds);
  }
  if (plainBinary) {
    return plainBinaryPage(encoded, span, bounds);
  }
  if (encoding === 'PLAIN') {
    return encodePlainFixed(encoded, start, end, nullCount, type);
  }
  if (encoding === 'RLE' && type === 'BOOLEAN' && nullCount === 0) {
    const bytes = new ByteWriter();
    writeLengthPrefixedRle(bytes, encoded, 1, start, end);
    return bytes.getBytes();
  }
}

export function encodeColumnPage(
  type: ParquetType,
  column: ColumnEncoding,
  span: PageSpan,
  nullCount: number,
  bounds: Bounds | undefined,
  settings: ColumnEncoder,
) {
  const { start, end } = span;
  const {
    adaptiveDelta, constant, encoded, encoding, indexes,
    longDelta, orderedDelta, physicalDictionary, preparedUtf8,
  } = column;
  const adaptive =
    (longDelta === undefined
      ? undefined
      : orderedInt64Page(encoded, start, end, longDelta)) ??
    (adaptiveDelta
      ? adaptiveDeltaPage(
          encoded, type, preparedUtf8, span, bounds !== undefined, orderedDelta,
        )
      : undefined);
  const pageEncoding = adaptive?.encoding ?? encoding;
  const asciiDelta =
    pageEncoding === 'DELTA_BYTE_ARRAY' && preparedUtf8?.ascii
      ? preparedUtf8
      : undefined;
  let bytes: Uint8Array | undefined;
  if (constant !== undefined) {
    bytes = encodeConstantDictionaryPage(end - start);
  } else if (indexes) {
    bytes = encodeDictionaryPage(
      indexes, start, end, nullCount,
      physicalDictionary ? physicalDictionary.length - 1 : undefined,
    );
  } else if (encoding === 'ALP') {
    const present = encoded.slice(start, end).filter((value) => value != null);
    bytes = encodeParquetAlp(
      present, type, settings.maxDecodedPageBytes, settings.columnName,
    );
  } else {
    bytes = adaptive?.bytes ??
      plainPageBytes(
        type, column, span, nullCount, bounds, asciiDelta, settings,
      );
  }
  return {
    pageEncoding, asciiDelta, adaptiveBounds: adaptive?.bounds, prepared: bytes,
  };
}

export type EncodedPage = ReturnType<typeof encodeColumnPage>;
