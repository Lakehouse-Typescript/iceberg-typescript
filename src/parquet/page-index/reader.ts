import {
  ColumnCryptoMetaDataField,
  ColumnIndexField,
  OffsetIndexField,
  PageLocationField,
} from '../thrift-fields.js';
import { readParquetRanges } from '../read/ranges.js';
import {
  readCompactStruct, wireList, wireStruct, type WireStruct,
} from '../thrift.js';
import type { ColumnChunk } from '../types.js';
import type {
  EncodedPageBounds, PageIndexKind, PageLocation, ParquetIndexSource,
  ParquetPageField,
} from '../page-index.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

export interface Page {
  start: number;
  end: number;
  bounds?: EncodedPageBounds;
  nulls?: bigint;
  nans?: bigint;
}

// Optional advisory metadata should stay small relative to a data read.
const maxIndexBytes = 256 * bytesPerKibibyte;
const indexReaders = 4;

export interface IndexRead<T> {
  range: readonly [number, number];
  column: number;
  kind: PageIndexKind;
  decode(index: WireStruct): T | undefined;
}

export function indexRange(
  offset: bigint | undefined,
  length: number | undefined,
  footerOffset: bigint,
): readonly [number, number] | undefined {
  if (
    offset === undefined ||
    offset < 4n ||
    length === undefined ||
    !Number.isSafeInteger(length) ||
    length <= 0 ||
    length > maxIndexBytes ||
    offset + BigInt(length) > footerOffset
  ) {
    return;
  }
  return [Number(offset), Number(offset) + length];
}

function parseIndex(bytes: Uint8Array, authenticated: boolean) {
  const reader = {
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    offset: 0,
  };
  const index = readCompactStruct(reader);
  // parquet-java can seal the Thrift backing buffer with its unused zero bytes.
  if (
    reader.offset === bytes.byteLength ||
    (authenticated && bytes.subarray(reader.offset).every((byte) => byte === 0))
  ) {
    return index;
  }
}

export async function readIndexes<T>(
  source: ParquetIndexSource,
  requests: readonly (IndexRead<T> | undefined)[],
): Promise<(T | undefined)[]> {
  const results = Array<T | undefined>(requests.length).fill(undefined);
  await readParquetRanges(
    (start, end) => source.read(start, end),
    requests.flatMap((request, slot) => {
      if (!request) {
        return [];
      }
      const [start, end] = request.range;
      const cached = source.cached?.get(start, end);
      if (cached) {
        try {
          results[slot] = request.decode(cached);
        } catch {
          /* A damaged optional index must not affect results. */
        }
        return [];
      }
      return [
        {
          start,
          end,
          resolve(bytes: Uint8Array) {
            const plaintext = source.open
              ? source.open(bytes, request.column, request.kind)
              : bytes;
            const index = parseIndex(plaintext, source.open !== undefined);
            if (index) {
              results[slot] = request.decode(index);
              if (results[slot] !== undefined) {
                source.cached?.remember(start, end, index);
              }
            }
          },
          reject() {
            // A damaged optional index must not affect results or its
            // neighbors.
          },
        },
      ];
    }),
    maxIndexBytes,
    indexReaders,
  );
  return results;
}

export function localChunk(chunk: ColumnChunk, source: ParquetIndexSource) {
  if (chunk.file_path || chunk.encrypted_column_metadata) {
    return;
  }
  const encryption = chunk.crypto_metadata;
  if (
    source.open
      ? !encryption ||
        !Object.hasOwn(
          encryption,
          ColumnCryptoMetaDataField.encryptionWithFooterKey,
        )
      : encryption !== undefined
  ) {
    return;
  }
  return chunk.meta_data;
}

export function offsetIndex(
  source: ParquetIndexSource,
  chunk: ColumnChunk,
  column: number,
  rows: number,
  footerOffset: bigint,
): IndexRead<PageLocation[]> | undefined {
  const meta = localChunk(chunk, source);
  const range = indexRange(
    chunk.offset_index_offset,
    chunk.offset_index_length,
    footerOffset,
  );
  if (!meta || !range) {
    return;
  }
  const chunkStart = meta.dictionary_page_offset || meta.data_page_offset;
  const chunkEnd = chunkStart + meta.total_compressed_size;
  if (
    chunkStart < 4n ||
    meta.data_page_offset < chunkStart ||
    chunkEnd > footerOffset ||
    meta.data_page_offset >= chunkEnd
  ) {
    return;
  }
  const firstPage = meta.data_page_offset;
  const rowLimit = BigInt(rows);
  return {
    range,
    column,
    kind: 'offset',
    decode(index) {
      const entries = wireList(index[OffsetIndexField.pageLocations]);
      if (!entries?.length || entries.length > rows) {
        return;
      }
      let end = firstPage;
      let previousRow = -1n;
      const locations: PageLocation[] = [];
      for (const raw of entries) {
        const entry = wireStruct(raw);
        const offset = entry?.[PageLocationField.offset];
        const size = entry?.[PageLocationField.compressedPageSize];
        const firstRow = entry?.[PageLocationField.firstRowIndex];
        if (
          typeof offset !== 'bigint' ||
          offset !== end ||
          typeof size !== 'number' ||
          !Number.isInteger(size) ||
          size <= 0 ||
          typeof firstRow !== 'bigint' ||
          firstRow <= previousRow ||
          firstRow >= rowLimit
        ) {
          return;
        }
        locations.push({
          offset,
          compressed_page_size: size,
          first_row_index: firstRow,
        });
        end = offset + BigInt(size);
        previousRow = firstRow;
      }
      if (locations[0]?.first_row_index === 0n && end === chunkEnd) {
        return locations;
      }
    },
  };
}

function count(value: unknown, length: bigint): bigint | undefined {
  if (typeof value === 'bigint' && value >= 0n && value <= length) {
    return value;
  }
}

function columnIndexLists(index: WireStruct, length: number) {
  if (
    index[ColumnIndexField.boundaryOrder] !== 0 &&
    index[ColumnIndexField.boundaryOrder] !== 1 &&
    index[ColumnIndexField.boundaryOrder] !== 2
  ) {
    return;
  }
  const nullPages = wireList(index[ColumnIndexField.nullPages]);
  const mins = wireList(index[ColumnIndexField.minValues]);
  const maxes = wireList(index[ColumnIndexField.maxValues]);
  const nullCounts = wireList(index[ColumnIndexField.nullCounts]);
  const nanCounts = wireList(index[ColumnIndexField.nanCounts]);
  if (
    nullPages?.length !== length ||
    mins?.length !== length ||
    maxes?.length !== length ||
    (index[ColumnIndexField.nullCounts] !== undefined &&
      nullCounts?.length !== length) ||
    (index[ColumnIndexField.nanCounts] !== undefined &&
      nanCounts?.length !== length)
  ) {
    return;
  }
  return { nullPages, mins, maxes, nullCounts, nanCounts };
}

function consistentPageCounts(
  nil: boolean,
  min: Uint8Array,
  max: Uint8Array,
  nulls: bigint | undefined,
  nans: bigint | undefined,
  length: bigint,
): boolean {
  if (nil) {
    return (
      !min.length && !max.length && (nulls === undefined || nulls === length)
    );
  }
  return nulls !== length && (nulls ?? 0n) + (nans ?? 0n) !== length;
}

function columnPage(
  { nullPages, mins, maxes, nullCounts, nanCounts }: NonNullable<
    ReturnType<typeof columnIndexLists>
  >,
  field: ParquetPageField,
  i: number,
  start: number,
  end: number,
): Page | undefined {
  const length = BigInt(end - start);
  const nil = nullPages[i];
  const min = mins[i];
  const max = maxes[i];
  const nulls = count(nullCounts?.[i], length);
  const nans = field.floating
    ? count(nanCounts?.[i], length - (nulls ?? (nil ? length : 0n)))
    : undefined;
  if (
    typeof nil !== 'boolean' ||
    !(min instanceof Uint8Array) ||
    !(max instanceof Uint8Array) ||
    (nullCounts !== undefined && nulls === undefined) ||
    (field.floating && nanCounts !== undefined && nans === undefined) ||
    !consistentPageCounts(nil, min, max, nulls, nans, length)
  ) {
    return;
  }
  const bounds = nil ? undefined : field.bounds(min, max);
  if (!nil && !bounds) {
    return;
  }
  return {
    start,
    end,
    ...(bounds && { bounds }),
    ...(nil ? { nulls: length } : nulls !== undefined && { nulls }),
    ...(nans !== undefined && { nans }),
  };
}

export function columnPages(
  index: WireStruct,
  field: ParquetPageField,
  rows: number,
  locations: readonly PageLocation[],
): Page[] | undefined {
  const lists = columnIndexLists(index, locations.length);
  if (!lists) {
    return;
  }
  const pages: Page[] = [];
  for (const [i, location] of locations.entries()) {
    const start = Number(location.first_row_index);
    const end = Number(locations[i + 1]?.first_row_index ?? rows);
    const page = columnPage(lists, field, i, start, end);
    if (!page) {
      return;
    }
    pages.push(page);
  }
  return pages;
}
