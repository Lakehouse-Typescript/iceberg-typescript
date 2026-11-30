import type { ParquetPageLimits } from './limits.js';
import { IcebergError } from '../../errors.js';
import type {
  AsyncBuffer,
  ColumnData,
  Compressors,
} from '../types.js';
import {
  assembleParquetNestedField,
} from './nested.js';
import {
  packParquetUtf8List,
  packedUtf8ListElement,
} from './lists.js';
import { unpackUtf8 } from '../../rows/packed-utf8.js';
import type { ParquetLevelSegment } from './nested.js';
import type { ParquetGroupRetention } from './scan/group-retention.js';
import {
  decodeFlatParquetRun,
  flatParquetColumnDecoder,
  nestedParquetColumnDecoder,
} from './pages.js';
import { parquetCompressors } from './values.js';
import { decodeFlatParquetInWorker } from './worker-pool.js';
import { prepareParquetGzip } from './gzip-run.js';

import type {
  ColumnRead, FlatIndexedRead, IndexedRead, NestedReadPlan, PageRead, ReadRun,
} from './chunk-plan.js';
import { bytesPerKibibyte, bytesPerKibibyteBigInt } from '../../units/bytes.js';

export {
  planFlatParquetRead, planFlatIndexedParquetRead, planNestedParquetRead,
} from './chunk-plan.js';

async function readRun(
  file: AsyncBuffer,
  start: number,
  end: number,
): Promise<ArrayBuffer> {
  const input = await file.slice(start, end);
  if (input.byteLength !== end - start) {
    throw new IcebergError('INVALID_RESPONSE', 'Unexpected Parquet byte count');
  }
  return input;
}

async function withParquetInput(
  file: AsyncBuffer,
  start: number,
  end: number,
  retention: ParquetGroupRetention,
  consume: (input: ArrayBuffer) => void | Promise<void>,
): Promise<void> {
  const scratch = retention.transient();
  try {
    const input = await scratch.read(end - start, () =>
      readRun(file, start, end),
    );
    await consume(input);
  } finally {
    scratch.release();
  }
}

type ReadPage = (
  page: PageRead, consume: (input: ArrayBuffer) => void,
) => Promise<void>;

function speculativePageReader(
  file: AsyncBuffer, retention: ParquetGroupRetention,
): ReadPage {
  return ({ offset, end }, consume) =>
    withParquetInput(file, offset, end, retention, consume);
}

interface FlatParquetDecodeOptions {
  nativeUtf8?: boolean | undefined;
  serialDecode?: true | undefined;
  signal?: AbortSignal | undefined;
  requestWorker?: (() => void) | undefined;
  pageLimits?: ParquetPageLimits | undefined;
  retention?: ParquetGroupRetention | undefined;
  prefixRows?: number | undefined;
  prepareGzip?: boolean;
  inFlightReadBytes?: number | undefined;
}

async function readFlatRun(
  file: AsyncBuffer, start: number, end: number,
): Promise<Uint8Array> {
  return file.readOwned
    ? file.readOwned(start, end)
    : new Uint8Array(await file.slice(start, end));
}

const speculativeColumnBytes = 64 * bytesPerKibibyte;
// Keep the skipped bytes bounded across one projected chunk read.
const speculativeColumnOverfetch = bytesPerKibibyte;

function speculativeColumnRuns(
  runs: readonly ReadRun<ColumnRead>[], maxReadBytes: number,
): ReadRun<ColumnRead>[] {
  let remainingGap = speculativeColumnOverfetch;
  return runs.flatMap((run) => {
    const { start, end, ranges } = run;
    const length = end - start;
    const selected = ranges.reduce((sum, column) =>
      sum + column.end - column.offset, 0);
    const gap = length - selected;
    if (length <= maxReadBytes && gap <= remainingGap) {
      remainingGap -= gap;
      return [run];
    }
    return ranges.map((column) => ({
      start: column.offset, end: column.end, ranges: [column],
    }));
  });
}

async function readSpeculativeParquetColumns(
  runs: readonly ReadRun<ColumnRead>[],
  retention: ParquetGroupRetention,
  read: (start: number, end: number, columns: ColumnRead[]) => Promise<void>,
  maxReadBytes: number,
): Promise<void> {
  const readColumn = (column: ColumnRead) =>
    read(column.offset, column.end, [column]);
  const reads = speculativeColumnRuns(runs, maxReadBytes);
  const readRun = ({ start, end, ranges }: ReadRun<ColumnRead>) =>
    read(start, end, ranges);
  if (reads.length > 1 && reads.length <= 4) {
    const length = reads.reduce((sum, { start, end }) => sum + end - start, 0);
    // Reserve each small range before any sibling starts decoding.
    if (length <= speculativeColumnBytes && retention.canReadTogether(length)) {
      await Promise.all(reads.map(readRun));
      return;
    }
  }
  for (const run of reads) {
    const { start, end, ranges } = run;
    if (ranges.length === 1 || retention.canReadTogether(end - start)) {
      await readRun(run);
    } else {
      for (const column of ranges) {
        await readColumn(column);
      }
    }
  }
}

export async function readFlatParquetChunks(
  file: AsyncBuffer,
  runs: readonly ReadRun<ColumnRead>[],
  compressors: Compressors,
  onChunk: (chunk: ColumnData) => void,
  {
    nativeUtf8 = false,
    serialDecode,
    signal,
    requestWorker,
    pageLimits, prepareGzip = true,
    retention,
    prefixRows, inFlightReadBytes,
  }: FlatParquetDecodeOptions = {},
): Promise<void> {
  async function decode(
    input: Uint8Array,
    start: number,
    ranges: readonly ColumnRead[],
    rowsPerRange?: number,
    local = false,
    borrowed = false,
  ): Promise<void> {
    signal?.throwIfAborted();
    // Small integer pairs decode faster here than after a copy and worker round
    // trip.
    const localIntegers =
      file.inlineSmallIntegerRuns &&
      ranges.length === 2 &&
      ranges.every(
        ({ rowStart, rowEnd, column, element }) =>
          rowEnd - rowStart <= 16_384 &&
          element.repetition_type === 'REQUIRED' &&
          column.type === 'INT32' &&
          !element.logical_type &&
          !element.converted_type &&
          (column.codec === 'SNAPPY' || column.codec === 'UNCOMPRESSED') &&
          column.total_uncompressed_size <= 128n * bytesPerKibibyteBigInt,
      );
    const pending =
      !local &&
      !localIntegers &&
      prefixRows === undefined &&
      compressors === parquetCompressors &&
      decodeFlatParquetInWorker(
        input,
        start,
        ranges,
        nativeUtf8,
        signal,
        requestWorker,
        rowsPerRange,
        pageLimits,
      );
    const decoded = pending && (await pending);
    signal?.throwIfAborted();
    if (decoded) {
      for (const page of decoded) {
        onChunk(page);
      }
      return;
    }
    const gzip = prepareGzip && !retention &&
      compressors === parquetCompressors &&
      prepareParquetGzip(input, start, ranges, pageLimits, signal, prefixRows);
    const prepared = gzip && await gzip;
    (gzip ? signal : undefined)?.throwIfAborted();
    decodeFlatParquetRun(
      input,
      start,
      ranges,
      prepared ? { ...compressors, GZIP: prepared } : compressors,
      nativeUtf8,
      onChunk,
      pageLimits,
      borrowed,
      prefixRows,
    );
  }
  if (retention?.speculative()) {
    await readSpeculativeParquetColumns(
      runs, retention,
      (start, end, columns) =>
        withParquetInput(file, start, end, retention, (input) =>
          decode(new Uint8Array(input), start, columns, undefined, true),
        ),
      Math.min(speculativeColumnBytes, inFlightReadBytes ?? Infinity),
    );
    return;
  }
  const wideRowLimit = serialDecode ? 16_384 : 16_383;
  await Promise.all(
    runs.map(async ({ start, end, ranges }) => {
      const borrowed = file.view !== undefined;
      const input = file.view
        ? file.view(start, end)
        : await readFlatRun(file, start, end);
      if (input.byteLength !== end - start) {
        throw new IcebergError(
          'INVALID_RESPONSE', 'Unexpected Parquet byte count',
        );
      }
      if (
        nativeUtf8 &&
        ranges.length >= 12 &&
        ranges.every(
          (range) =>
            range.rowEnd - range.rowStart >= 4_096 &&
            range.rowEnd - range.rowStart <= wideRowLimit,
        )
      ) {
        // Wide row groups have enough column work to decode half alongside the
        // worker.
        const size = Math.ceil(ranges.length / 2);
        await Promise.all([
          decode(input, start, ranges.slice(0, size), 4_096, false, borrowed),
          decode(input, start, ranges.slice(size), undefined, true, borrowed),
        ]);
      } else {
        await decode(input, start, ranges, undefined, false, borrowed);
      }
    }),
  );
}

export async function readFlatIndexedParquetChunks(
  file: AsyncBuffer,
  plan: FlatIndexedRead,
  compressors: Compressors,
  onChunk: (chunk: ColumnData) => void,
  pageLimits?: ParquetPageLimits,
  retention?: ParquetGroupRetention,
  prefixRows?: number,
): Promise<void> {
  if (retention?.speculative()) {
    const readPage = speculativePageReader(file, retention);
    for (const column of plan.columns) {
      await readIndexedFlatColumn(
        column, readPage, compressors, onChunk, false, pageLimits, prefixRows,
      );
    }
    return;
  }
  const { pending, readPage } = readIndexedInputs(file, plan.runs);
  const columns = plan.columns.map((column) =>
    readIndexedFlatColumn(
      column, readPage, compressors, onChunk, false, pageLimits, prefixRows,
    ),
  );
  await Promise.all([...pending, ...columns]);
}

function readIndexedInputs(
  file: AsyncBuffer,
  runs: readonly ReadRun<PageRead>[],
) {
  const inputs = new Map<
    PageRead,
    { start: number; input: Promise<ArrayBuffer> }
  >();
  const pending: Promise<ArrayBuffer>[] = [];
  for (const { start, end, ranges } of runs) {
    const input = readRun(file, start, end);
    pending.push(input);
    const fetch = { start, input };
    for (const page of ranges) {
      inputs.set(page, fetch);
    }
  }
  return {
    pending,
    async readPage(
      page: PageRead, consume: (input: ArrayBuffer) => void,
    ): Promise<void> {
      const fetch = inputs.get(page);
      if (!fetch) {
        throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet page input');
      }
      const input = await fetch.input;
      const length = page.end - page.offset;
      const relative = page.offset - fetch.start;
      consume(
        input.byteLength === length
          ? input
          : input.slice(relative, relative + length),
      );
    },
  };
}

async function readIndexedFlatColumn(
  { column, pages }: IndexedRead,
  readPage: ReadPage,
  compressors: Compressors,
  onChunk: (chunk: ColumnData) => void,
  packed = false,
  pageLimits?: ParquetPageLimits,
  prefixRows?: number,
): Promise<void> {
  const decode = flatParquetColumnDecoder(
    column.column,
    column.element,
    compressors,
    packed ? 'all' : undefined,
    pageLimits,
    onChunk,
  );
  for (const page of pages) {
    const keep = prefixRows !== undefined && page.rowStart < prefixRows &&
      prefixRows < page.rowEnd ? prefixRows - page.rowStart : undefined;
    await readPage(page, (bytes) => decode(
      new Uint8Array(bytes), page.offset, page.rowStart, page.rowEnd,
      false, keep,
    ));
  }
}

export async function readNestedParquetChunks(
  file: AsyncBuffer,
  plan: NestedReadPlan,
  compressors: Compressors,
  onChunk: (chunk: ColumnData) => void,
  packed = false,
  pageLimits?: ParquetPageLimits,
  retention?: ParquetGroupRetention,
): Promise<void> {
  const readField = (readPage: ReadPage, field: NestedParquetField) =>
    readNestedParquetField(
      field, readPage, compressors, onChunk, packed, pageLimits,
      retention?.speculative() ? retention.transient() : undefined,
    );
  if (retention?.speculative()) {
    const readPage = speculativePageReader(file, retention);
    for (const field of plan.fields) {
      await readField(readPage, field);
    }
  } else {
    const { pending, readPage } = readIndexedInputs(file, plan.runs);
    await Promise.all([
      ...pending, ...plan.fields.map((field) => readField(readPage, field)),
    ]);
  }
}

type NestedParquetField = NestedReadPlan['fields'][number];

async function readNestedParquetField(
  { shape: { root, leaves }, columns, ranges }: NestedParquetField,
  readPage: ReadPage,
  compressors: Compressors,
  onChunk: (chunk: ColumnData) => void,
  packed: boolean,
  pageLimits: ParquetPageLimits | undefined,
  scratch: ParquetGroupRetention | undefined,
): Promise<void> {
  try {
    if (!root.children.length && !root.repetition) {
      const [column] = columns;
      if (!column) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Missing Parquet flat column',
        );
      }
      return readIndexedFlatColumn(
        column,
        readPage,
        compressors,
        onChunk,
        packed,
        pageLimits,
      );
    }
    const [range] = ranges;
    const listElement =
      packed && range && ranges.length === 1 && packedUtf8ListElement(root);
    async function readColumn(
      { column, pages }: IndexedRead, index: number,
    ): Promise<ParquetLevelSegment[]> {
      const leaf = leaves[index];
      if (!leaf) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Missing Parquet nested column',
        );
      }
      const decode = nestedParquetColumnDecoder(
        column.column,
        leaf.element,
        compressors,
        leaf,
        leaf === listElement,
        pageLimits,
        scratch?.retain,
      );
      const segments: ParquetLevelSegment[] = [];
      function decodePage(page: PageRead, bytes: ArrayBuffer): void {
        const { rowStart, rowEnd, offset } = page;
        const complete =
          offset === column.offset &&
          page.end === column.end &&
          rowStart === column.rowStart &&
          rowEnd === column.rowEnd;
        const data = decode(bytes, offset, rowEnd - rowStart, complete);
        if (data.length) {
          segments.push({ rowStart, rowEnd, pages: data });
        }
      }
      for (const page of pages) {
        await readPage(page, (bytes) => decodePage(page, bytes));
      }
      return segments;
    }
    let input: ParquetLevelSegment[][];
    if (scratch) {
      input = [];
      for (const [index, column] of columns.entries()) {
        input.push(await readColumn(column, index));
      }
    } else {
      input = await Promise.all(columns.map(readColumn));
    }
    if (listElement && range) {
      const [segments] = input;
      const segment = segments?.[0];
      if (
        segment?.rowStart === range[0] &&
        segment.rowEnd === range[1] &&
        segments?.length === 1
      ) {
        const column = packParquetUtf8List(root, listElement, segment);
        if (column) {
          onChunk(column);
          return;
        }
      }
      unpackNestedUtf8(segments ?? []);
    }
    assembleParquetNestedField(root, leaves, input, ranges, onChunk);
  } finally {
    scratch?.release();
  }
}

function unpackNestedUtf8(segments: readonly ParquetLevelSegment[]): void {
  for (const segment of segments) {
    for (const page of segment.pages) {
      if (page.packedUtf8) {
        page.values = unpackUtf8(page.packedUtf8);
      }
    }
  }
}
