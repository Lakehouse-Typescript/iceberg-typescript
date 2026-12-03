import { requiredValue } from '../../../required-value.js';
import { Buffer } from 'node:buffer';
import type { IcebergType } from '../../../metadata/index.js';
import type { ColumnData as ParquetChunk } from '../../types.js';
import { deferredUtf8Backing } from '../../../rows/packed-utf8.js';
import type { PackedUtf8 } from '../../../rows/packed-utf8.js';
import { canonicalParquetSpan, parquetPageAt } from './page-values.js';

export type ParquetColumnAppender = ((
  target: unknown[],
  start: number,
  end: number,
  excluded?: Uint8Array,
) => void) & {
  appendPositions(
    target: unknown[],
    positions: readonly number[],
    count: number,
  ): void;
};

type DictionaryBacking = ReturnType<typeof deferredUtf8Backing>;
type NativeValueReader = (
  page: ParquetChunk,
  offset: number,
  dictionaryEntry?: number | null,
) => unknown;

function createDictionaryIndexReader() {
  let dictionaryRows: PackedUtf8 | undefined;
  let rowDictionary: DictionaryBacking = undefined;
  let nextDictionaryRow = 0;
  let nextDictionaryIndex = 0;

  return (source: PackedUtf8, row: number): number | null | undefined => {
    if (source !== dictionaryRows) {
      dictionaryRows = source;
      rowDictionary = deferredUtf8Backing(source);
      nextDictionaryRow = 0;
      nextDictionaryIndex = 0;
    }
    if (!rowDictionary) {
      return;
    }
    if (!source.nullBitmap) {
      return rowDictionary.indexes[row];
    }
    if (row < nextDictionaryRow) {
      nextDictionaryRow = 0;
      nextDictionaryIndex = 0;
    }
    while (nextDictionaryRow < row) {
      const previous = nextDictionaryRow++;
      if (
        requiredValue(
          source.nullBitmap[previous >>> 3],
          "createDictionaryIndexReader null-bitmap byte",
        ) &
        (1 << (previous & 7))
      ) {
        nextDictionaryIndex++;
      }
    }
    const present =
      ((requiredValue(
        source.nullBitmap[row >>> 3],
        "createDictionaryIndexReader null-bitmap byte",
      ) & (1 << (row & 7))) !== 0);
    nextDictionaryRow++;
    return present ? rowDictionary.indexes[nextDictionaryIndex++] : null;
  };
}

function createPackedUtf8Reader() {
  let packed: PackedUtf8 | undefined;
  let bytes: Buffer | undefined;
  let dictionary: DictionaryBacking;
  let dictionaryBytes: Buffer | undefined;
  let dictionaryValues: (string | undefined)[] | undefined;

  return (
    source: PackedUtf8,
    offset: number,
    dictionaryEntry?: number | null,
  ): unknown => {
    if (source !== packed) {
      packed = source;
      dictionary = deferredUtf8Backing(source);
      if (dictionary) {
        dictionaryBytes = Buffer.from(
          dictionary.dictionary.data.buffer,
          dictionary.dictionary.data.byteOffset,
          dictionary.dictionary.data.byteLength,
        );
        dictionaryValues = new Array(dictionary.dictionary.length);
        bytes = undefined;
      } else {
        dictionary = undefined;
        dictionaryBytes = undefined;
        dictionaryValues = undefined;
        bytes = Buffer.from(
          source.data.buffer,
          source.data.byteOffset,
          source.data.byteLength,
        );
      }
    }
    const present =
      !source.nullBitmap ||
      ((requiredValue(
        source.nullBitmap[offset >>> 3],
        "createPackedUtf8Reader null-bitmap byte",
      ) & (1 << (offset & 7))) !== 0);
    if (!present) {
      return null;
    }
    const entry = dictionaryEntry === undefined && !source.nullBitmap
      ? dictionary?.indexes[offset]
      : dictionaryEntry ?? undefined;
    const text = entry === undefined ? undefined : dictionaryValues?.[entry];
    if (text !== undefined) {
      return text;
    }
    if (
      entry !== undefined && dictionary && dictionaryBytes && dictionaryValues
    ) {
      const start = requiredValue(
        dictionary.dictionary.valueOffsets[entry],
        "createPackedUtf8Reader valueOffsets boundary",
      );
      const end = requiredValue(
        dictionary.dictionary.valueOffsets[entry + 1],
        "createPackedUtf8Reader valueOffsets boundary",
      );
      const value = dictionaryBytes.toString('utf8', start, end);
      dictionaryValues[entry] = value;
      return value;
    }
    bytes ??= Buffer.from(
      source.data.buffer,
      source.data.byteOffset,
      source.data.byteLength,
    );
    return bytes.toString(
      'utf8', source.valueOffsets[offset], source.valueOffsets[offset + 1],
    );
  };
}

function createNativeValueReader(): NativeValueReader {
  const readUtf8 = createPackedUtf8Reader();
  return (page, offset, dictionaryEntry) => {
    const integer = page.packedInt32;
    if (integer) {
      const present =
        !integer.nullBitmap ||
        (requiredValue(
          integer.nullBitmap[offset >>> 3],
          "createNativeValueReader null-bitmap byte",
        ) &
          (1 << (offset & 7))) !== 0;
      return present ? requiredValue(
        integer.intValues[offset],
        "createNativeValueReader intValues element",
      ) : null;
    }
    const source = page.packedUtf8;
    return source
      ? readUtf8(source, offset, dictionaryEntry)
      : page.columnData[offset];
  };
}

export function nativeParquetAppender(
  type: IcebergType,
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  firstPage: number,
  allowNull = false,
): ParquetColumnAppender | undefined {
  if (
    !canonicalParquetSpan(
      type,
      pages,
      start,
      end,
      firstPage,
      allowNull ? 'nullable' : 'required',
      allowNull,
    )
  ) {
    return;
  }
  let index = firstPage;
  const readValue = createNativeValueReader();
  const dictionaryIndexAt = createDictionaryIndexReader();

  return Object.assign(
    (target: unknown[], start: number, end: number,
      excluded?: Uint8Array) => {
      let destination = target.length;
      if (!excluded) {
        target.length += end - start;
      }
      for (let row = start; row < end;) {
        let page = parquetPageAt(pages, index);
        while (page.rowEnd <= row) {
          page = parquetPageAt(pages, ++index);
        }
        const { rowStart, rowEnd } = page;
        const limit = Math.min(end, rowEnd);
        if (excluded) {
          for (; row < limit; row++) {
            if (!excluded[row - start]) {
              target.push(readValue(page, row - rowStart));
            }
          }
        } else {
          for (
            let offset = row - rowStart;
            offset < limit - rowStart;
            offset++
          ) {
            target[destination++] = readValue(page, offset);
          }
          row = limit;
        }
      }
    },
    {
      appendPositions(
        target: unknown[], positions: readonly number[], count: number,
      ) {
        let pageIndex = firstPage;
        let page = parquetPageAt(pages, pageIndex);
        for (let position = 0; position < count; position++) {
          const row = positions[position];
          if (row === undefined) {
            throw new RangeError('Missing Parquet row position');
          }
          while (page.rowEnd <= row) {
            page = parquetPageAt(pages, ++pageIndex);
          }
          const offset = row - page.rowStart;
          const dictionaryEntry = page.packedUtf8
            ? dictionaryIndexAt(page.packedUtf8, offset)
            : undefined;
          target.push(readValue(page, offset, dictionaryEntry));
        }
      },
    },
  );
}
