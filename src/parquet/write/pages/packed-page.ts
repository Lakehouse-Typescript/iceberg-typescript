import { IcebergError } from '../../../errors.js';
import {
  littleEndian,
  maxParquetPageField,
} from '../../format.js';
import { crc32 } from 'node:zlib';
import type { DecodedArray, Encoding, ParquetType } from '../../types.js';
import { ByteWriter } from './byte-writer.js';
import type { ColumnEncoder } from '../types.js';
import {
  writeDeltaBytes,
  writeDeltaInt32,
  writeDeltaInt64,
} from '../../delta.js';
import {
  writeLengthPrefixedRle, writeRleBitPackedHybridRange,
} from '../../hybrid-encoding.js';
import type { PageData } from '../column/nested-values.js';
import { writeDefinitionLevels } from '../column/definition-levels.js';
import type { PageSpan } from '../column/pages.js';
import { writePageHeader } from './page-header.js';
import { encodePlainFixed, writePlain } from '../../plain.js';
import { writeDictionaryIndices } from '../encoding/dictionary.js';
import { checkParquetPageLimit } from './page-limits.js';


function encodeByteStreamSplit(
  values: DecodedArray,
  type: ParquetType,
  length?: number,
): Uint8Array {
  const count = values.length;
  if (!count) {
    return new Uint8Array();
  }
  let width: number | undefined;
  if (type === 'INT32' || type === 'FLOAT') {
    width = 4;
  } else if (type === 'INT64' || type === 'DOUBLE') {
    width = 8;
  } else {
    width = length;
  }
  if (!width) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Missing fixed width for byte-stream split encoding of ${type}`,
    );
  }
  let input: Uint8Array;
  if (littleEndian && (type === 'FLOAT' || type === 'DOUBLE')) {
    const native =
      type === 'FLOAT' ? new Float32Array(count) : new Float64Array(count);
    for (let index = 0; index < count; index++) {
      const value = values[index];
      if (typeof value !== 'number') {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Expected a floating-point value in byte-stream split page',
        );
      }
      native[index] = value;
    }
    input = new Uint8Array(native.buffer);
  } else {
    const fixed = encodePlainFixed(values, 0, count, 0, type);
    if (fixed) {
      input = fixed;
    } else {
      const plain = new ByteWriter(count * width);
      writePlain(plain, values, type, length);
      input = plain.getBytes();
    }
  }
  const output = new Uint8Array(input.length);
  const source = new DataView(input.buffer, input.byteOffset, input.byteLength);
  for (let byte = 0; byte < width; byte++) {
    const start = byte * count;
    for (let index = 0; index < count; index++) {
      output[start + index] = source.getUint8(index * width + byte);
    }
  }
  return output;
}

export function encodePackedValues(
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
  encoding: Encoding,
): Uint8Array {
  if (encoding === 'BYTE_STREAM_SPLIT') {
    return encodeByteStreamSplit(values, type, width);
  }
  const bytes = new ByteWriter();
  switch (encoding) {
    case 'DELTA_BINARY_PACKED':
      if (type === 'INT32') {
        writeDeltaInt32(bytes, values);
      } else if (type === 'INT64') {
        writeDeltaInt64(bytes, values);
      } else {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Cannot delta-encode Parquet physical type ${type}`,
        );
      }
      break;
    case 'DELTA_LENGTH_BYTE_ARRAY':
      writeDeltaBytes(bytes, values, false);
      break;
    case 'DELTA_BYTE_ARRAY':
      writeDeltaBytes(bytes, values, true);
      break;
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Parquet data page encoding ${encoding}`,
      );
  }
  return bytes.getBytes();
}

export interface DataPageWrite {
  writer: ByteWriter;
  column: ColumnEncoder;
  type: ParquetType;
  encoding: Encoding;
  pageData: PageData;
  values: DecodedArray;
  span: PageSpan;
  prepared?: Uint8Array | undefined;
}

function encodeDataPageLevels(
  page: PageData,
  span: PageSpan,
) {
  const {
    repetitionLevels,
    maxRepetitionLevel, maxDefinitionLevel,
  } = page;
  const { start, end } = span;
  const levels =
    maxDefinitionLevel || maxRepetitionLevel ? new ByteWriter() : undefined;
  const repetitionLength =
    levels && maxRepetitionLevel
      ? writeRleBitPackedHybridRange(
          levels,
          repetitionLevels,
          Math.ceil(Math.log2(maxRepetitionLevel + 1)),
          start,
          end,
        )
      : 0;
  const definitionLength =
    levels ? writeDefinitionLevels(levels, page, span) : 0;
  return { levelBytes: levels?.getBytes(), repetitionLength, definitionLength };
}

export function writeDataPageV2({
  writer,
  column,
  type,
  encoding,
  pageData,
  prepared,
  span,
  values,
}: DataPageWrite): number {
  const { element, codec, compressors } = column;
  const { levelBytes, repetitionLength, definitionLength } =
    encodeDataPageLevels(pageData, span);
  const nulls = pageData.maxDefinitionLevel ? span.nullCount : 0;

  const body =
    prepared ??
    encodePageValues(
      nulls ? values.filter((value) => value != null) : values,
      type,
      element.type_length,
      encoding,
    );
  const levelsSize = levelBytes?.length ?? 0;
  const decodedSize = levelsSize + body.length;
  checkParquetPageLimit(
    decodedSize, column.maxDecodedPageBytes, 'decoded bytes', column.columnName,
  );
  const compress = compressors[codec];
  const compressed = body.length ? compress?.(body) : undefined;
  const uncompressed =
    compress !== undefined &&
    (compressed === undefined || compressed.length > body.length + 1);
  const payload = uncompressed ? body : (compressed ?? body);
  const storedSize = levelsSize + payload.length;
  checkParquetPageLimit(
    storedSize, maxParquetPageField, 'stored bytes', column.columnName,
  );
  const start = writer.offset;
  const levelChecksum = levelBytes?.length ? crc32(levelBytes) : 0;
  const checksum = payload.length
    ? crc32(payload, levelChecksum)
    : levelChecksum;
  writePageHeader(writer, {
    type: 'DATA_PAGE_V2',
    uncompressedSize: decodedSize,
    compressedSize: storedSize,
    valueCount: span.end - span.start,
    nullCount: nulls,
    rowCount: span.rowCount,
    encoding,
    definitionLength,
    repetitionLength,
    checksum: checksum | 0,
    ...(uncompressed && { uncompressed: true }),
  });
  const headerSize = writer.offset - start;
  if (levelBytes) {
    writer.appendBytes(levelBytes);
  }
  writer.appendBytes(payload);
  return headerSize + levelsSize + body.length;
}

function encodePageValues(
  values: DecodedArray,
  type: ParquetType,
  width: number | undefined,
  encoding: Encoding,
): Uint8Array {
  switch (encoding) {
    case 'PLAIN': {
      const bytes = new ByteWriter();
      writePlain(bytes, values, type, width);
      return bytes.getBytes();
    }
    case 'RLE': {
      if (type !== 'BOOLEAN') {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'RLE encoding requires a Parquet BOOLEAN column',
        );
      }
      const bytes = new ByteWriter();
      writeLengthPrefixedRle(bytes, values, 1);
      return bytes.getBytes();
    }
    case 'RLE_DICTIONARY': {
      const bytes = new ByteWriter();
      writeDictionaryIndices(bytes, values);
      return bytes.getBytes();
    }
    default:
      return encodePackedValues(values, type, width, encoding);
  }
}
