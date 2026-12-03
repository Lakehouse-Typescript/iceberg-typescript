import { ColumnCryptoMetaDataField } from '../thrift-fields.js';
import type { ParquetPageLimits } from '../read/limits.js';
import { IcebergError } from '../../errors.js';
import type { BufferRangeFile } from '../../io/files/file-io.js';
import type { ParquetGroupRetention } from '../read/scan/group-retention.js';
import { parquetPageAt } from '../page-index.js';
import type {
  PageLocation, PageRanges, ParquetPageSelection,
} from '../page-index.js';
import {
  ownParquetRange, readParquetRanges, type ParquetRangeRead,
} from '../read/file/ranges.js';
import type { ColumnMetaData, RowGroup } from '../types.js';
import { chunkRange, type CryptoContext } from './modules.js';
import { openColumn, openColumnPage } from './open-column.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const maxCombinedChunkBytes = 2 * bytesPerMebibyte;

export interface PlainChunk {
  column: ColumnMetaData;
  bytes: Uint8Array;
  dataOffset: number;
  dictionary: boolean;
  pages?: PageLocation[];
}

interface ModularWindow {
  range: PageRanges[number];
  locations: ParquetPageSelection['locations'];
  dictionaries: Map<number, Buffer>;
  file: BufferRangeFile;
  dictionaryRetention?: ParquetGroupRetention | undefined;
}

export interface ReaderOptions {
  file: BufferRangeFile;
  start: number;
  context: CryptoContext;
  ctr: boolean;
  pageLimits?: ParquetPageLimits | undefined;
}

type Read = (start: number, end: number) => Promise<Buffer>;

interface GroupColumn {
  column: ColumnMetaData;
  range: ReturnType<typeof chunkRange>;
  encrypted: boolean;
  index: number;
  rowGroup: number;
  rows: bigint;
}

async function readWindow(
  { context, ctr, pageLimits }: ReaderOptions,
  { column, range, encrypted, index, rowGroup, rows }: GroupColumn,
  read: Read,
  window: ModularWindow,
  pages: readonly PageLocation[],
  scratch?: ParquetGroupRetention,
): Promise<PlainChunk> {
  const openPage = (bytes: Buffer, page: number | undefined): Buffer => {
    if (!encrypted) {
      return bytes;
    }
    const result = openColumnPage(
      bytes, 0, context, rowGroup, index, page, ctr, pageLimits,
    );
    if (result.end !== bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Parquet page size does not match the offset index',
      );
    }
    return Buffer.concat(result.parts);
  };
  const first = parquetPageAt(pages, window.range[0]);
  const last = parquetPageAt(pages, window.range[1] - 1);
  const firstPage = pages[first];
  const lastPage = pages[last];
  if (!firstPage || !lastPage) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing Parquet offset-index window',
    );
  }
  const from = Number(firstPage.offset);
  const to = Number(lastPage.offset) + lastPage.compressed_page_size;
  const cached = window.dictionaries.get(index);
  async function loadDictionary(): Promise<Buffer | undefined> {
    if (!range.dictionary || cached) {
      return cached;
    }
    const input = await read(range.start, Number(column.data_page_offset));
    const dictionary = openPage(input, undefined);
    window.dictionaryRetention?.retain(dictionary);
    window.dictionaries.set(index, dictionary);
    return dictionary;
  }
  const dictionaryBytes = loadDictionary();
  const [dictionary, bytes] = await Promise.all([
    dictionaryBytes,
    scratch ? dictionaryBytes.then(() => read(from, to)) : read(from, to),
  ]);
  const parts: Uint8Array[] = dictionary ? [dictionary] : [];
  const dataOffset = dictionary?.length ?? 0;
  let offset = dataOffset;
  const translated: PageLocation[] = [];
  for (let i = first; i <= last; i++) {
    const page = pages[i];
    if (!page) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing Parquet offset-index page',
      );
    }
    const begin = Number(page.offset) - from;
    const clear = openPage(
      bytes.subarray(begin, begin + page.compressed_page_size),
      i,
    );
    scratch?.retain(clear);
    translated.push({
      offset: BigInt(offset),
      compressed_page_size: clear.length,
      first_row_index: page.first_row_index,
      ...(i === last && { endRow: pages[i + 1]?.first_row_index ?? rows }),
    });
    parts.push(clear);
    offset += clear.length;
  }
  return {
    column,
    bytes: Buffer.concat(parts, offset),
    dataOffset,
    dictionary: range.dictionary,
    pages: translated,
  };
}

async function readGroupColumn(
  options: ReaderOptions,
  chunk: RowGroup['columns'][number],
  index: number,
  rowGroup: number,
  rows: bigint,
  selected: ReadonlySet<string>,
  read: Read,
  window?: ModularWindow,
  scratch?: ParquetGroupRetention,
): Promise<PlainChunk | undefined> {
  if (chunk.file_path || chunk.encrypted_column_metadata || !chunk.meta_data) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Parquet columns with separate keys or files are unavailable',
    );
  }
  const column = chunk.meta_data;
  if (!selected.has(JSON.stringify(column.path_in_schema))) {
    return;
  }
  const range = chunkRange(column, options.start);
  const encrypted = chunk.crypto_metadata;
  if (
    encrypted &&
    !Object.hasOwn(
      encrypted,
      ColumnCryptoMetaDataField.encryptionWithFooterKey,
    )
  ) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Parquet column requires a separate key',
    );
  }
  const pages = window?.locations[JSON.stringify(column.path_in_schema)];
  if (window && pages) {
    const source = {
      column, range, encrypted: Boolean(encrypted), index, rowGroup, rows,
    };
    return readWindow(options, source, read, window, pages, scratch);
  }
  const bytes = await read(range.start, range.start + range.size);
  const result = encrypted
    ? openColumn(
        bytes, options.context, rowGroup, index, range.dictionary,
        options.ctr, options.pageLimits,
        scratch?.retain,
      )
    : {
        bytes,
        dataOffset: Number(column.data_page_offset) - range.start,
      };
  return { ...result, dictionary: range.dictionary, column };
}

export async function readGroupColumns(
  options: ReaderOptions,
  group: RowGroup,
  ordinal: number,
  selected: ReadonlySet<string>,
  window?: ModularWindow,
  scratch?: ParquetGroupRetention,
  readSignal?: AbortSignal,
): Promise<(PlainChunk | undefined)[]> {
  if (scratch) {
    const data = window?.file ?? options.file;
    const columns: (PlainChunk | undefined)[] = [];
    for (const [index, chunk] of group.columns.entries()) {
      readSignal?.throwIfAborted();
      const pages = scratch.transient();
      const read: Read = (start, end) =>
        pages.read(end - start, async () => {
          const bytes = await data.read(start, end - start, readSignal);
          const owned = bytes.byteLength === bytes.buffer.byteLength;
          return pages.speculative() && !owned
            ? ownParquetRange(bytes)
            : bytes;
        });
      try {
        const decoded = await readGroupColumn(
          options, chunk, index, group.ordinal ?? ordinal, group.num_rows,
          selected, read, window, pages,
        );
        scratch.retain(decoded?.bytes);
        columns.push(decoded);
      } finally {
        pages.release();
      }
    }
    return columns;
  }
  const controller = new AbortController();
  const requests: ParquetRangeRead[] = [];
  const read: Read = (start, end) =>
    new Promise<Buffer>((resolve, reject) => {
      requests.push({
        start,
        end,
        resolve(bytes) {
          resolve(
            Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
          );
        },
        reject,
      });
    });
  const columns = group.columns.map((chunk, index) =>
    readGroupColumn(
      options, chunk, index, group.ordinal ?? ordinal, group.num_rows,
      selected, read, window,
    ),
  );
  const result = Promise.all(columns).then(
    (value) => ({ value }),
    (error: unknown) => {
      controller.abort(error);
      return { error };
    },
  );
  const signal = controller.signal;
  const data = window?.file ?? options.file;
  await readParquetRanges(
    (from, to) => data.read(from, to - from, signal),
    requests,
    maxCombinedChunkBytes,
    group.columns.length,
    signal,
  );
  const settled = await result;
  if ('error' in settled) {
    await Promise.allSettled(columns);
    throw settled.error;
  }
  return settled.value;
}
