import {
  DataPageHeaderField,
  DataPageHeaderV2Field,
} from '../../thrift-fields.js';
import { IcebergError } from '../../../errors.js';
import { packUtf8Dictionary, unpackUtf8 } from '../../../rows/packed-utf8.js';
import type { PackedUtf8 } from '../../../rows/packed-utf8.js';
import {
  parquetEncodingId as encodings,
} from '../../format.js';
import { readParquetAlp } from '../encoding/alp.js';
import { uniformBinaryWidth, type UniformBinaryPage } from './binary.js';
import { ParquetReadCursor } from '../file/cursor.js';
import {
  dictionaryIndexes,
  dictionaryValues,
  nullableDictionaryValues,
  packPlainUtf8,
  readIntDictionary,
  utf8PageBudget,
} from '../encoding/dictionary.js';
import type { ColumnDictionary } from '../encoding/dictionary.js';
import type { LevelValues } from '../encoding/levels.js';
import {
  countPageRows,
  countPresentValues,
  isolateParquetPayload,
  nonNegative,
  readPagePayloadV1,
  readPagePayloadV2,
} from './body.js';
export { inflate, nonNegative } from './body.js';
import {
  readParquetDeltaBytes,
  readParquetDeltaInt32,
  readParquetDeltaInt64,
  readParquetHybrid,
} from '../encoding/packed.js';
import {
  parquetUtf8Value,
  readParquetPlain,
} from '../values/index.js';
import type { WireStruct } from '../../thrift.js';
import { dataPageHeader } from './framing.js';
import { decodeFlatPagePrefix } from './prefix.js';
import type {
  ColumnMetaData,
  Compressors,
  DecodedArray,
  SchemaElement,
} from '../../types.js';

export interface ParquetLevels {
  definition: number;
  repetition: number;
}

export interface ParquetLevelPage {
  definitions: LevelValues | undefined;
  repetitions: LevelValues | undefined;
  values: DecodedArray;
  count: number;
  rows: number;
  packedUtf8?: PackedUtf8;
  uniformBinary?: UniformBinaryPage;
}

export type DecodedPage = ParquetLevelPage & {
  convert: ((value: unknown) => unknown) | undefined;
  expandedNulls?: true;
  sourceCount?: number;
};

export function plain(
  bytes: Uint8Array,
  count: number,
  column: ColumnMetaData,
  element: SchemaElement,
  utf8 = false,
): DecodedArray {
  const values = readParquetPlain(
    bytes,
    column.type,
    count,
    element.type_length,
    utf8,
  );
  if (!values) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet PLAIN page length');
  }
  return values;
}

function byteStreamSplit(
  body: Uint8Array,
  count: number,
  column: ColumnMetaData,
  element: SchemaElement,
): DecodedArray {
  if (!count && !body.length) {
    return [];
  }
  const width = body.length / count;
  if (!Number.isSafeInteger(width) || width <= 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet byte-stream split length',
    );
  }
  const combined = new Uint8Array(body.length);
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
  for (let byte = 0; byte < width; byte++) {
    const start = byte * count;
    for (let index = 0; index < count; index++) {
      combined[index * width + byte] = view.getUint8(start + index);
    }
  }
  return plain(combined, count, column, element);
}

function deltaBytes(
  cursor: ParquetReadCursor,
  count: number,
  encoding: number,
  column: ColumnMetaData,
  element: SchemaElement,
): DecodedArray {
  if (
    column.type !== 'BYTE_ARRAY' &&
    (encoding !== encodings.DELTA_BYTE_ARRAY ||
      column.type !== 'FIXED_LEN_BYTE_ARRAY')
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet delta byte-array type',
    );
  }
  const decoded = readParquetDeltaBytes(
    cursor,
    count,
    encoding === encodings.DELTA_BYTE_ARRAY,
  );
  if (
    column.type === 'FIXED_LEN_BYTE_ARRAY' &&
    decoded.some((value) => value.length !== element.type_length)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet fixed-length delta value',
    );
  }
  return decoded;
}

function isDictionaryEncoding(encoding: number): boolean {
  return (
    encoding === encodings.RLE_DICTIONARY ||
    encoding === encodings.PLAIN_DICTIONARY
  );
}

function readDictionaryValues(
  body: Uint8Array,
  count: number,
  dictionary: DecodedArray | undefined,
): DecodedArray {
  if (count && dictionary instanceof Int32Array) {
    return readIntDictionary(body, count, dictionary);
  }
  const indexes = dictionaryIndexes(body, count, dictionary?.length);
  if (!count) {
    return [];
  }
  if (!dictionary) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Parquet dictionary');
  }
  return dictionaryValues(dictionary, indexes);
}

function dataValues(
  body: Uint8Array,
  count: number,
  encoding: number,
  column: ColumnMetaData,
  element: SchemaElement,
  dictionary: DecodedArray | undefined,
): DecodedArray {
  if (encoding === encodings.PLAIN) {
    return plain(body, count, column, element);
  }
  if (encoding === encodings.ALP) {
    return !count && !body.length
      ? []
      : readParquetAlp(body, count, column.type);
  }
  if (encoding === encodings.BYTE_STREAM_SPLIT) {
    return byteStreamSplit(body, count, column, element);
  }
  if (isDictionaryEncoding(encoding)) {
    return readDictionaryValues(body, count, dictionary);
  }

  const cursor = new ParquetReadCursor(body);
  let values: DecodedArray;
  if (encoding === encodings.RLE && column.type === 'BOOLEAN') {
    if (!count && !body.length) {
      return [];
    }
    const numeric = new Uint8Array(count);
    readParquetHybrid(cursor.take(cursor.uint32()), 1, numeric);
    const decoded = new Array<boolean>(count);
    for (let index = 0; index < count; index++) {
      decoded[index] = numeric[index] === 1;
    }
    values = decoded;
  } else if (
    encoding === encodings.DELTA_BINARY_PACKED &&
    (column.type === 'INT32' || column.type === 'INT64')
  ) {
    if (!count && !body.length) {
      return [];
    }
    values =
      column.type === 'INT32'
        ? readParquetDeltaInt32(cursor, count)
        : readParquetDeltaInt64(cursor, count);
  } else if (
    encoding === encodings.DELTA_LENGTH_BYTE_ARRAY ||
    encoding === encodings.DELTA_BYTE_ARRAY
  ) {
    if (!count && !body.length) {
      return [];
    }
    values = deltaBytes(cursor, count, encoding, column, element);
  } else {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet data-page encoding ${encoding}`,
    );
  }
  if (cursor.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing Parquet page values',
    );
  }
  return values;
}

type PageShape = Pick<
  ParquetLevelPage, 'definitions' | 'repetitions' | 'count' | 'rows'
>;

function packedPage(shape: PageShape, packedUtf8: PackedUtf8): DecodedPage {
  return { ...shape, values: [], convert: undefined, packedUtf8 };
}

function decodePackedDictionaryPage(
  shape: PageShape,
  payload: Uint8Array,
  present: number,
  repeated: boolean,
  dictionary: ColumnDictionary,
  packedDictionary: PackedUtf8,
): DecodedPage {
  const { definitions, count } = shape;
  const indexes = dictionaryIndexes(
    payload,
    present,
    packedDictionary.length,
  );
  const packedUtf8 = repeated
    ? packUtf8Dictionary(
        packedDictionary,
        indexes,
        present,
        undefined,
        utf8PageBudget,
        'Parquet',
      )
    : packUtf8Dictionary(
        packedDictionary,
        indexes,
        count,
        definitions,
        utf8PageBudget,
        'Parquet',
      );
  if (packedUtf8) {
    return packedPage(shape, packedUtf8);
  }
  const values = dictionaryValues(
    (dictionary.values ??= unpackUtf8(packedDictionary)),
    indexes,
  );
  return { ...shape, values, convert: undefined };
}

function decodeDeltaText(
  payload: Uint8Array,
  present: number,
  encoding: number,
): Uint8Array[] | string[] {
  const cursor = new ParquetReadCursor(payload);
  const decoded = readParquetDeltaBytes(
    cursor,
    present,
    encoding === encodings.DELTA_BYTE_ARRAY,
    true,
  );
  if (cursor.remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing Parquet page values',
    );
  }
  return decoded;
}

export interface ParquetPageDecoder {
  column: ColumnMetaData;
  element: SchemaElement;
  compressors: Compressors;
  levels: ParquetLevels;
  convert: DecodedPage['convert'];
  packedText: { plain: boolean };
  expandDictionaryNulls: boolean;
  uniformBinary?: boolean;
  maxValues: number;
}

function decodeTextDictionaryPage(
  shape: PageShape,
  payload: Uint8Array,
  present: number,
  dictionary: ColumnDictionary,
  { levels, expandDictionaryNulls, column, convert }: ParquetPageDecoder,
): DecodedPage | undefined {
  const packed = dictionary.packed;
  if (packed) {
    return decodePackedDictionaryPage(
      shape, payload, present, levels.repetition !== 0, dictionary, packed,
    );
  }
  const { definitions, count } = shape;
  const entries = dictionary.values;
  if (
    expandDictionaryNulls && column.type === 'BYTE_ARRAY' &&
    convert === parquetUtf8Value && Array.isArray(entries) &&
    definitions && present < count
  ) {
    const indexes = dictionaryIndexes(payload, present, entries.length);
    return {
      ...shape,
      values: nullableDictionaryValues(
        entries, indexes, definitions, levels.definition,
      ),
      convert: undefined,
      expandedNulls: true,
    };
  }
}

function decodePageValues(
  shape: PageShape,
  payload: Uint8Array,
  present: number,
  encoding: number,
  dictionary: ColumnDictionary | undefined,
  decoder: ParquetPageDecoder,
): DecodedPage {
  const { definitions, count } = shape;
  const { levels, column, element, convert, packedText } = decoder;
  const dictionaryEncoding = isDictionaryEncoding(encoding);
  const textDictionary = dictionaryEncoding && dictionary &&
    decodeTextDictionaryPage(shape, payload, present, dictionary, decoder);
  if (textDictionary) {
    return textDictionary;
  }
  const utf8 = column.type === 'BYTE_ARRAY' && convert === parquetUtf8Value;
  const plainText = utf8 && encoding === encodings.PLAIN;
  const deltaText =
    utf8 &&
    (encoding === encodings.DELTA_BYTE_ARRAY ||
      encoding === encodings.DELTA_LENGTH_BYTE_ARRAY);
  if (plainText && packedText.plain && levels.repetition === 0) {
    const packedUtf8 = packPlainUtf8(
      payload,
      present,
      count,
      definitions,
      levels.definition,
    );
    if (packedUtf8) {
      return packedPage(shape, packedUtf8);
    }
  }
  let values: DecodedArray;
  if (deltaText && (present || payload.length)) {
    values = decodeDeltaText(payload, present, encoding);
  } else {
    values = plainText
      ? plain(payload, present, column, element, true)
      : dataValues(
          payload,
          present,
          encoding,
          column,
          element,
          dictionary?.values,
        );
  }
  return {
    ...shape,
    values,
    convert:
      plainText ||
      (deltaText && typeof values[0] === 'string') ||
      dictionaryEncoding
        ? undefined
        : convert,
  };
}

export function dataPage(
  header: WireStruct,
  body: Uint8Array,
  size: number,
  remaining: number,
  dictionary: ColumnDictionary | undefined,
  decoder: ParquetPageDecoder,
  borrowed?: ArrayBufferLike,
  prefixRows?: number,
): DecodedPage {
  const { levels, column, compressors, maxValues } = decoder;
  const { v2, details, count } = dataPageHeader(header, remaining, maxValues);
  const readPayload = v2 ? readPagePayloadV2 : readPagePayloadV1;
  const { definitions, repetitions, payload } = readPayload(
    details, body, size, count, levels, column, compressors,
  );
  const rows = countPageRows(repetitions, count, levels.repetition);
  if (
    v2 &&
    (details[DataPageHeaderV2Field.numRows] !== rows || repetitions?.[0])
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected Parquet column row coverage',
    );
  }
  const present = countPresentValues(definitions, count, levels.definition);
  // parquet-java writes -1 when page statistics are disabled. The levels still
  // determine the value count.
  if (
    v2 &&
    details[DataPageHeaderV2Field.numNulls] !== -1 &&
    details[DataPageHeaderV2Field.numNulls] !== count - present
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet page null count');
  }
  const encoding = nonNegative(
    v2
      ? details[DataPageHeaderV2Field.encoding]
      : details[DataPageHeaderField.encoding],
    'page encoding',
  );
  if (decoder.uniformBinary && encoding === encodings.PLAIN) {
    const width = uniformBinaryWidth(payload, count);
    if (width !== undefined) {
      const keep = prefixRows === undefined || prefixRows <= 0
        ? count : Math.min(count, prefixRows);
      const bytes = keep < count
        ? Uint8Array.from(payload.subarray(0, keep * (width + 4)))
        : isolateParquetPayload(payload, borrowed, column.type, true, false);
      return {
        definitions, repetitions, values: [], convert: undefined,
        count: keep, rows: keep, sourceCount: count,
        uniformBinary: { bytes, width },
      };
    }
  }
  if (
    prefixRows !== undefined && prefixRows > 0 && prefixRows <= count / 2 &&
    levels.repetition === 0
  ) {
    const visible = decodeFlatPagePrefix(
      payload, present, encoding, dictionary, decoder,
      definitions?.subarray(0, prefixRows), prefixRows, count,
    );
    if (visible) {
      return visible;
    }
  }
  return decodePageValues(
    { definitions, repetitions, count, rows },
    isolateParquetPayload(
      payload, borrowed, column.type,
      encoding === encodings.PLAIN, decoder.convert === parquetUtf8Value,
    ),
    present,
    encoding,
    dictionary,
    decoder,
  );
}
