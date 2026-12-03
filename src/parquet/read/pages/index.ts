import { requiredValue } from '../../../required-value.js';
import { PageHeaderField } from '../../thrift-fields.js';
import { IcebergError } from '../../../errors.js';
import { parquetPageTypeId, parquetDecodedPrimitive } from '../../format.js';
import { crc32 } from 'node:zlib';
import { parquetUniformBinaryChunk } from './binary.js';
import { packUtf8, unpackUtf8 } from '../../../rows/packed-utf8.js';
import type { PackedUtf8 } from '../../../rows/packed-utf8.js';
import type { LevelValues } from '../encoding/levels.js';
import { defaultParquetPageLimits, parquetPageSizes } from '../limits.js';
import type { ParquetPageLimits } from '../limits.js';
import { utf8PageBudget } from '../encoding/dictionary.js';
import type { ColumnDictionary } from '../encoding/dictionary.js';
import { decodeDictionaryPage } from './dictionary.js';
import { dataPage } from './data-page.js';
import { nonNegative } from './body.js';
import { flatDataPageRows } from './framing.js';
import type {
  DecodedPage,
  ParquetLevelPage,
  ParquetLevels,
  ParquetPageDecoder,
} from './data-page.js';
import {
  parquetDecodedValueReader,
  parquetUtf8Value,
} from '../values/index.js';
import {
  expandParquetNulls,
  parquetStructParentValidity,
} from './values.js';
import { readCompactStruct } from '../../thrift.js';
import type {
  ColumnData,
  ColumnMetaData,
  Compressors,
  DecodedArray,
  SchemaElement,
} from '../../types.js';
import type { NullableInt32Slice } from '../../../rows/batches.js';

export type { ParquetLevelPage, ParquetLevels }
  from './data-page.js';

type PackedTextMode = 'all' | 'delta';

function parquetColumnDecoder(
  column: ColumnMetaData,
  element: SchemaElement,
  compressors: Compressors,
  levels: ParquetLevels,
  packedText?: PackedTextMode,
  packedPlain = packedText === 'all',
  pageLimits = defaultParquetPageLimits,
  flat = false,
) {
  const convert = parquetDecodedValueReader(element);
  const decoder: ParquetPageDecoder = {
    column, element, compressors, levels, convert,
    packedText: { plain: packedPlain },
    expandDictionaryNulls: flat,
    uniformBinary: flat && column.type === 'BYTE_ARRAY' &&
      !element.logical_type && !element.converted_type &&
      levels.definition === 0 && element.structLeafDefinition === undefined,
    maxValues: pageLimits.values,
  };
  const packedTextDictionary =
    packedText === 'all' &&
    column.type === 'BYTE_ARRAY' &&
    convert === parquetUtf8Value;
  let dictionary: ColumnDictionary | undefined;
  let sawData = false;
  return (
    input: Uint8Array,
    offset: number,
    limit: number,
    onPage: (page: DecodedPage, pageStart: number) => void,
    borrowed: boolean,
    prefixRows?: number,
  ): number => {
    const reader = {
      view: new DataView(input.buffer, input.byteOffset, input.byteLength),
      offset: 0,
    };
    const borrowedBuffer = borrowed ? input.buffer : undefined;
    let count = 0;
    let previousV2 = false;
    while (reader.offset < input.length) {
      const page = reader.offset;
      const header = readCompactStruct(reader);
      const { stored: compressed, decoded: size } =
        parquetPageSizes(header, pageLimits);
      if (compressed > input.length - reader.offset) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Invalid Parquet page size at byte ${offset + page}`,
        );
      }
      const body = input.subarray(reader.offset, reader.offset + compressed);
      reader.offset += compressed;
      if (
        header[PageHeaderField.crc] !== undefined &&
        (crc32(body) | 0) !== header[PageHeaderField.crc]
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Parquet page checksum mismatch at byte ${offset + page}`,
        );
      }
      switch (header[PageHeaderField.type]) {
        case parquetPageTypeId.DATA_PAGE:
        case parquetPageTypeId.DATA_PAGE_V2: {
          sawData = true;
          const needed =
            prefixRows === undefined ? undefined : prefixRows - count;
          if (needed !== undefined && needed <= 0) {
            count += flatDataPageRows(
              header, limit - count, decoder.maxValues,
            );
            break;
          }
          const data = dataPage(
            header, body, size, limit - count, dictionary, decoder,
            borrowedBuffer, needed,
          );
          if ((count === 0 || previousV2) && data.repetitions?.[0]) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Invalid Parquet page row boundary',
            );
          }
          if (data.count) {
            previousV2 =
              header[PageHeaderField.type] === parquetPageTypeId.DATA_PAGE_V2;
          }
          onPage(data, count);
          count += data.sourceCount ?? data.count;
          break;
        }
        case parquetPageTypeId.DICTIONARY_PAGE:
          dictionary = decodeDictionaryPage(
            header[PageHeaderField.dictionaryPageHeader],
            body,
            size,
            !dictionary && !sawData,
            packedTextDictionary,
            decoder,
            borrowedBuffer,
          );
          break;
        default:
          // Extension pages carry no rows for this reader.
          nonNegative(header[PageHeaderField.type], 'page type');
      }
    }
    return count;
  };
}

export function parquetUtf8Chunk(
  columnName: string,
  rowStart: number,
  rowEnd: number,
  packed: PackedUtf8,
): ColumnData {
  let values: (string | null)[] | undefined;
  return {
    columnName,
    rowStart,
    rowEnd,
    utf8: true,
    packedUtf8: packed,
    ...(!packed.nullCount && { decodedStrings: true }),
    get columnData() {
      return (values ??= unpackUtf8(packed));
    },
  };
}

function packedScalarChunk(
  name: string, row: number, page: DecodedPage,
): ColumnData | undefined {
  const end = row + page.count;
  if (page.packedUtf8) {
    return parquetUtf8Chunk(name, row, end, page.packedUtf8);
  }
  if (page.uniformBinary) {
    return parquetUniformBinaryChunk(name, row, end, page.uniformBinary);
  }
}

function parquetInt32Chunk(
  columnName: string,
  rowStart: number,
  length: number,
  present: Int32Array | unknown[],
  definitions: LevelValues,
  presentLevel: number,
): ColumnData {
  const intValues = new Int32Array(length);
  const nullBitmap = new Uint8Array(Math.ceil(length / 8));
  let position = 0;
  for (let row = 0; row < length; row++) {
    if (definitions[row] !== presentLevel) {
      continue;
    }
    const value: unknown = present[position++];
    if (typeof value !== 'number') {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing Parquet physical integer',
      );
    }
    intValues[row] = value;
    const byte = row >>> 3;
    nullBitmap[byte] = requiredValue(
      nullBitmap[byte],
      "parquetInt32Chunk null-bitmap byte",
    ) | (1 << (row & 7));
  }
  return parquetPackedInt32Chunk(columnName, rowStart, {
    length,
    intValues,
    nullBitmap,
    nullCount: length - position,
  });
}

export function parquetPackedInt32Chunk(
  columnName: string,
  rowStart: number,
  packedInt32: NullableInt32Slice,
): ColumnData {
  const { length, intValues, nullBitmap } = packedInt32;
  let unpacked: (number | null)[] | undefined;
  return {
    columnName,
    rowStart,
    rowEnd: rowStart + length,
    packedInt32,
    get columnData() {
      if (!unpacked) {
        unpacked = new Array<number | null>(length);
        for (let row = 0; row < length; row++) {
          const valid =
            !nullBitmap ||
            ((requiredValue(
              nullBitmap[row >>> 3],
              "columnData null-bitmap byte",
            ) & (1 << (row & 7))) !== 0);
          unpacked[row] = valid ? requiredValue(
            intValues[row],
            "columnData intValues element",
          ) : null;
        }
      }
      return unpacked;
    },
  };
}

function invalidColumnCoverage(): never {
  throw new IcebergError(
    'CORRUPT_DATA', 'Unexpected Parquet column row coverage',
  );
}

export function flatParquetColumnDecoder(
  column: ColumnMetaData,
  element: SchemaElement,
  compressors: Compressors,
  packedText?: PackedTextMode,
  pageLimits?: ParquetPageLimits,
  onChunk?: (chunk: ColumnData) => void,
) {
  const utf8 =
    column.type === 'BYTE_ARRAY' &&
    parquetDecodedValueReader(element) === parquetUtf8Value;
  const packStrings = utf8 && packedText === 'all';
  const decodedPrimitive = !element.converted_type && !element.logical_type
    ? parquetDecodedPrimitive(column.type)
    : undefined;
  const packInts =
    packedText !== undefined &&
    column.type === 'INT32' &&
    element.repetition_type === 'OPTIONAL';
  const structLeaf = element.structLeafDefinition !== undefined;
  const definition =
    element.structLeafDefinition ??
    Number(element.repetition_type === 'OPTIONAL');
  // Dictionary and delta readers take binary validity. Plain pages also accept
  // struct levels.
  const decode = parquetColumnDecoder(
    column,
    element,
    compressors,
    { definition, repetition: 0 },
    utf8 && !structLeaf ? packedText : undefined,
    packStrings,
    pageLimits,
    true,
  );
  return (
    bytes: Uint8Array | ArrayBuffer, offset: number, start: number, end: number,
    borrowed = false, prefixRows?: number,
  ): ColumnData[] => {
    const chunks: ColumnData[] = [];
    const emit = onChunk ?? ((chunk: ColumnData) => { chunks.push(chunk); });
    let retainedEnd = start;
    const decoded = decode(
      bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
      offset, end - start,
      (page, pageStart) => {
        const row = start + pageStart;
        const { values, definitions, count, convert } = page;
        if (!count) {
          return;
        }
        function append(chunk: ColumnData): void {
          if (structLeaf && definitions) {
            chunk.structParentValidity =
              parquetStructParentValidity(definitions, count);
          }
          emit(chunk);
          retainedEnd = row + count;
        }
        const packedScalar = packedScalarChunk(element.name, row, page);
        if (packedScalar) {
          append(packedScalar);
          return;
        }
        if (
          packInts &&
          definitions &&
          !convert &&
          values.length !== count &&
          (values instanceof Int32Array ||
            (Array.isArray(values) && !values.length))
        ) {
          append(
            parquetInt32Chunk(
              element.name, row, count, values, definitions, definition,
            ),
          );
          return;
        }
        let data: DecodedArray;
        if (values.length !== count) {
          data = expandParquetNulls(page, definition);
        } else {
          data = convert
            ? Array.from<unknown, unknown>(values, convert)
            : values;
        }
        const packed =
          packStrings && Array.isArray(data)
            ? packUtf8(data, element.name, utf8PageBudget)
            : undefined;
        const hasNulls = page.expandedNulls || values.length !== count;
        append(
          packed
            ? parquetUtf8Chunk(element.name, row, row + count, packed)
            : {
                columnName: element.name,
                rowStart: row,
                rowEnd: row + count,
                columnData: data,
                ...(utf8 && {
                  utf8: true,
                  ...(!hasNulls && { decodedStrings: true }),
                }),
                ...(decodedPrimitive && { decodedPrimitive }),
                ...(hasNulls && { hasNulls: true }),
              },
        );
      },
      borrowed, prefixRows,
    );
    if (
      decoded !== end - start || retainedEnd < start + (prefixRows ?? decoded)
    ) {
      invalidColumnCoverage();
    }
    return chunks;
  };
}

export interface FlatParquetRange {
  offset: number;
  end: number;
  rowStart: number;
  rowEnd: number;
  column: ColumnMetaData;
  element: SchemaElement;
}

export function decodeFlatParquetRun(
  input: Uint8Array,
  start: number,
  ranges: readonly FlatParquetRange[],
  compressors: Compressors,
  packStrings: boolean,
  onChunk: (page: ColumnData) => void,
  pageLimits?: ParquetPageLimits,
  borrowed = false,
  prefixRows?: number,
): void {
  const minPackedUtf8Rows = 1024;
  for (const column of ranges) {
    const from = column.offset - start;
    const end = column.end - start;
    const restricted = from !== 0 || end !== input.byteLength;
    const bytes = restricted ? input.subarray(from, end) : input;
    let packedText: PackedTextMode | undefined;
    if (packStrings) {
      if (column.rowEnd - column.rowStart >= minPackedUtf8Rows) {
        packedText = 'all';
      } else {
        packedText = 'delta';
      }
    } else {
      packedText = undefined;
    }
    const decode = flatParquetColumnDecoder(
      column.column,
      column.element,
      compressors,
      packedText,
      pageLimits,
      onChunk,
    );
    decode(
      bytes, column.offset, column.rowStart, column.rowEnd,
      borrowed || restricted,
      prefixRows,
    );
  }
}

export function nestedParquetColumnDecoder(
  column: ColumnMetaData,
  element: SchemaElement,
  compressors: Compressors,
  levels: ParquetLevels,
  packedStrings = false,
  pageLimits?: ParquetPageLimits,
  onPage?: (page: ParquetLevelPage) => void,
) {
  const decode = parquetColumnDecoder(
    column,
    element,
    compressors,
    levels,
    packedStrings ? 'all' : undefined,
    packedStrings,
    pageLimits,
  );
  const limit = Number(column.num_values);
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet column value count',
    );
  }
  return (
    bytes: ArrayBuffer,
    offset: number,
    rowCount: number,
    complete: boolean,
  ): ParquetLevelPage[] => {
    const pages: ParquetLevelPage[] = [];
    let rows = 0;
    const count = decode(
      new Uint8Array(bytes),
      offset,
      levels.repetition ? limit : rowCount,
      (page) => {
        rows += page.rows;
        if (rows > rowCount) {
          invalidColumnCoverage();
        }
        if (page.count) {
          if (page.convert) {
            page.values = Array.from<unknown, unknown>(
              page.values,
              page.convert,
            );
          }
          onPage?.(page);
          pages.push(page);
        }
      },
      false,
    );
    if (rows !== rowCount) {
      invalidColumnCoverage();
    }
    if (complete && count !== limit) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected Parquet column value count',
      );
    }
    return pages;
  };
}
