import { parquetPageTypeId } from '../../parquet/format.js';
import { readCompactStruct, wireStruct } from '../../parquet/thrift.js';
import {
  DataPageHeaderV2Field, PageHeaderField,
} from '../../parquet/thrift-fields.js';
import type { Compressors } from '../../parquet/types.js';
import type { ColumnRead } from '../../parquet/read/file/chunk-plan.js';
import {
  defaultParquetPageLimits, parquetPageSizes, type ParquetPageLimits,
} from '../../parquet/read/limits.js';
import { nonNegative } from '../../parquet/read/pages/body.js';
import { flatDataPageRows } from '../../parquet/read/pages/framing.js';
import { parquetCompressors } from '../../parquet/read/values/index.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';

interface GzipPage {
  from: number;
  end: number;
  size: number;
}

const maxPreparedBytes = 2 * bytesPerMebibyte;
const minPreparedPageBytes = 16 * bytesPerKibibyte;
// Limit what the native stream can enqueue before the size check runs.
const inflateInputBytes = 4096;

function gzipPage(
  header: ReturnType<typeof readCompactStruct>,
  from: number,
  stored: number,
  decoded: number,
): GzipPage | undefined {
  switch (header[PageHeaderField.type]) {
    case parquetPageTypeId.DATA_PAGE:
    case parquetPageTypeId.DICTIONARY_PAGE:
      return { from, end: from + stored, size: decoded };
    case parquetPageTypeId.DATA_PAGE_V2: {
      const details = wireStruct(header[PageHeaderField.dataPageHeaderV2]);
      if (!details || details[DataPageHeaderV2Field.isCompressed] === false) {
        return;
      }
      const levels = nonNegative(
        details[DataPageHeaderV2Field.definitionLevelsByteLength],
        'definition-level length',
      ) + nonNegative(
        details[DataPageHeaderV2Field.repetitionLevelsByteLength],
        'repetition-level length',
      );
      if (levels <= stored && levels <= decoded) {
        return {
          from: from + levels, end: from + stored, size: decoded - levels,
        };
      }
    }
  }
}

function planGzipPages(
  input: Uint8Array,
  start: number,
  columns: readonly ColumnRead[],
  limits: ParquetPageLimits,
  prefixRows: number | undefined,
): GzipPage[] | undefined {
  const pages: GzipPage[] = [];
  let prepared = 0;
  for (const { offset, end, column, rowStart, rowEnd } of columns) {
    if (column.codec !== 'GZIP') {
      continue;
    }
    const from = offset - start;
    const length = end - offset;
    const view = new DataView(input.buffer, input.byteOffset + from, length);
    const cursor = { view, offset: 0 };
    let rows = 0;
    while (
      cursor.offset < length && (prefixRows === undefined || rows < prefixRows)
    ) {
      const header = readCompactStruct(cursor);
      const { stored, decoded } = parquetPageSizes(header, limits);
      if (stored > length - cursor.offset) {
        return;
      }
      const page = gzipPage(header, from + cursor.offset, stored, decoded);
      cursor.offset += stored;
      const type = header[PageHeaderField.type];
      if (
        prefixRows !== undefined &&
        (type === parquetPageTypeId.DATA_PAGE ||
          type === parquetPageTypeId.DATA_PAGE_V2)
      ) {
        rows += flatDataPageRows(
          header, rowEnd - rowStart - rows, limits.values,
        );
      }
      if (!page || page.size < minPreparedPageBytes) {
        continue;
      }
      prepared += page.size;
      if (prepared > maxPreparedBytes) {
        return pages.length ? pages : undefined;
      }
      pages.push(page);
    }
  }
  if (pages.length) {
    return pages;
  }
}

async function inflateInBrowser(
  data: Uint8Array<ArrayBuffer>, size: number, signal: AbortSignal | undefined,
): Promise<Uint8Array | undefined> {
  let offset = 0;
  const source = new ReadableStream<BufferSource>({
    pull(controller) {
      const end = Math.min(data.length, offset + inflateInputBytes);
      controller.enqueue(data.subarray(offset, end));
      offset = end;
      if (offset === data.length) {
        controller.close();
      }
    },
  });
  let output: Uint8Array | undefined;
  let length = 0;
  const inflater = new DecompressionStream('gzip');
  const reader = source.pipeThrough(inflater, signal && { signal }).getReader();
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) {
        return length === size ? output : undefined;
      }
      if (next.value.length > size - length) {
        await reader.cancel();
        return;
      }
      if (!output && next.value.length === size) {
        output = next.value;
      } else {
        (output ??= new Uint8Array(size)).set(next.value, length);
      }
      length += next.value.length;
    }
  } catch {
    // The portable decoder also accepts concatenated members.
    signal?.throwIfAborted();
  } finally {
    reader.releaseLock();
  }
}

async function prepareGzipPages(
  input: Uint8Array<ArrayBuffer>,
  pages: GzipPage[],
  signal: AbortSignal | undefined,
): Promise<Compressors['GZIP']> {
  const fallback = parquetCompressors.GZIP;
  if (!fallback) {
    return;
  }
  const prepared = new Map<number, Uint8Array>();
  const concurrency = 4;
  for (let start = 0; start < pages.length; start += concurrency) {
    await Promise.all(pages.slice(start, start + concurrency).map(
      async ({ from, end, size }) => {
        try {
          const output = await inflateInBrowser(
            input.subarray(from, end), size, signal,
          );
          if (output) {
            prepared.set(from + input.byteOffset, output);
          }
        } catch {
          signal?.throwIfAborted();
        }
      },
    ));
  }
  if (prepared.size) {
    return (bytes, size) => {
      const output = prepared.get(bytes.byteOffset);
      if (output?.length === size) {
        prepared.delete(bytes.byteOffset);
        return output;
      }
      return fallback(bytes, size);
    };
  }
}

export function prepareParquetGzip(
  input: Uint8Array,
  start: number,
  columns: readonly ColumnRead[],
  limits: ParquetPageLimits | undefined,
  signal: AbortSignal | undefined,
  prefixRows: number | undefined,
): Promise<Compressors['GZIP']> | undefined {
  const { buffer, byteOffset, byteLength } = input;
  if (
    limits || typeof DecompressionStream !== 'function' ||
    !(buffer instanceof ArrayBuffer) ||
    !columns.some(({ column }) => column.codec === 'GZIP')
  ) {
    return;
  }
  let pages: GzipPage[] | undefined;
  try {
    pages = planGzipPages(
      input, start, columns, defaultParquetPageLimits, prefixRows,
    );
  } catch {
    // The normal decoder reports the page error in column order.
    return;
  }
  return pages && prepareGzipPages(
    new Uint8Array(buffer, byteOffset, byteLength), pages, signal,
  );
}
