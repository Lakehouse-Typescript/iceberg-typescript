import { IcebergError } from '../../errors.js';
import { lowerBound } from '../../values/binary-search.js';
import type { BufferRangeFile } from '../../io/file-io.js';
import type { ReadAheadBufferBudget } from '../../io/read-ahead-budget.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';

interface CachedRange {
  offset: number;
  bytes: Buffer;
}
const dictionaryBudget = 256 * bytesPerKibibyte;
const dictionaryLimit = 64;
const maxMergedPageRead = 2 * bytesPerMebibyte;
const maxPrefetchedPageBytes = 8 * bytesPerMebibyte;
const maxPageReadGap = 32 * bytesPerKibibyte;
const maxPageReadOverfetch = 128 * bytesPerKibibyte;

export interface ParquetByteRange {
  start: number;
  end: number;
}

export interface ParquetRangeRead extends ParquetByteRange {
  resolve(bytes: Uint8Array): void;
  reject(error: unknown): void;
}

export async function readParquetRanges(
  read: (start: number, end: number) => Promise<Uint8Array> | Uint8Array,
  requests: readonly ParquetRangeRead[],
  maxBytes: number,
  concurrency: number,
  signal?: AbortSignal,
): Promise<void> {
  const runs: { start: number; end: number; requests: ParquetRangeRead[] }[] =
    [];
  for (const request of requests.toSorted((a, b) => a.start - b.start)) {
    const { start, end } = request;
    const last = runs.at(-1);
    if (
      last &&
      start <= last.end &&
      Math.max(last.end, end) - last.start <= maxBytes
    ) {
      last.end = Math.max(last.end, end);
      last.requests.push(request);
    } else {
      runs.push({ start, end, requests: [request] });
    }
  }

  const retries: typeof runs = [];
  async function fetch({ start, end, requests }: (typeof runs)[number]) {
    let bytes: Uint8Array;
    try {
      signal?.throwIfAborted();
      bytes = await read(start, end);
      signal?.throwIfAborted();
      if (bytes.byteLength !== end - start) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'Unexpected Parquet byte count',
        );
      }
    } catch (error) {
      if (signal?.aborted || requests.length === 1) {
        for (const request of requests) {
          request.reject(error);
        }
      } else {
        // Retry the original ranges if the adapter could not serve their union.
        for (const request of requests) {
          retries.push({
            start: request.start,
            end: request.end,
            requests: [request],
          });
        }
      }
      return;
    }
    for (const request of requests) {
      try {
        request.resolve(
          requests.length === 1
            ? bytes
            : bytes.subarray(request.start - start, request.end - start),
        );
      } catch (error) {
        request.reject(error);
      }
    }
  }
  for (const planned of [runs, retries]) {
    for (let i = 0; i < planned.length; i += concurrency) {
      await Promise.all(planned.slice(i, i + concurrency).map(fetch));
    }
  }
}

export function coalesceParquetPageReads(
  ranges: readonly ParquetByteRange[],
): ParquetByteRange[] | undefined {
  const merged: ParquetByteRange[] = [];
  let overfetch = 0;
  for (const { start, end } of ranges.toSorted(
    (left, right) => left.start - right.start,
  )) {
    const last = merged.at(-1);
    const gap = last ? Math.max(0, start - last.end) : 0;
    if (
      last &&
      gap <= maxPageReadGap &&
      overfetch + gap <= maxPageReadOverfetch &&
      Math.max(last.end, end) - last.start <= maxMergedPageRead
    ) {
      last.end = Math.max(last.end, end);
      overfetch += gap;
    } else {
      merged.push({ start, end });
    }
  }
  if (
    merged.length < ranges.length &&
    merged.reduce((size, range) => size + range.end - range.start, 0) <=
      maxPrefetchedPageBytes
  ) {
    return merged;
  }
}

export function ownParquetRange(bytes: Uint8Array): Buffer {
  const copy = Buffer.allocUnsafeSlow(bytes.byteLength);
  copy.set(bytes);
  return copy;
}

async function fetchParquetPageReads(
  file: BufferRangeFile,
  ranges: readonly ParquetByteRange[],
  signal: AbortSignal | undefined,
  ownBuffers: boolean,
): Promise<CachedRange[]> {
  const results = new Array<CachedRange | undefined>(ranges.length);
  await readParquetRanges(
    (start, end) => file.read(start, end - start, signal),
    ranges.map(({ start, end }, index) => ({
      start,
      end,
      resolve(bytes) {
        results[index] = {
          offset: start,
          bytes: ownBuffers && bytes.byteLength !== bytes.buffer.byteLength
            ? ownParquetRange(bytes)
            : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
        };
      },
      reject() {
        /* An unavailable merged range can still be read one page at a time. */
      },
    })),
    maxMergedPageRead,
    4,
    signal,
  );
  signal?.throwIfAborted();
  return results.filter((range) => range !== undefined);
}

function prefetchedParquetRanges(
  file: BufferRangeFile,
  cached: CachedRange[],
  signal: AbortSignal | undefined,
  copyOnRead: boolean,
): BufferRangeFile {
  return {
    size: file.size,
    async read(start, length, requestSignal) {
      signal?.throwIfAborted();
      requestSignal?.throwIfAborted();
      const index =
        lowerBound(cached.length, (i) => {
          const entry = cached[i];
          return entry && entry.offset <= start ? -1 : 0;
        }) - 1;
      const entry = cached[index];
      if (
        entry &&
        Number.isSafeInteger(start) &&
        Number.isSafeInteger(length) &&
        length >= 0 &&
        start + length <= entry.offset + entry.bytes.length
      ) {
        const offset = start - entry.offset;
        const view = entry.bytes.subarray(offset, offset + length);
        return copyOnRead ? ownParquetRange(view) : view;
      }
      return file.read(start, length, requestSignal);
    },
  };
}

export async function openPrefetchedParquetPages(
  file: BufferRangeFile,
  ranges: readonly ParquetByteRange[],
  signal?: AbortSignal,
  budget?: ReadAheadBufferBudget,
  speculative = false,
): Promise<{ file: BufferRangeFile; close?: () => void }> {
  signal?.throwIfAborted();
  const release = budget?.tryReserve(
    ranges.reduce((bytes, { start, end }) => bytes + end - start, 0),
    speculative
      ? ranges.reduce((max, { start, end }) => Math.max(max, end - start), 0)
      : 0,
  );
  if (budget && !release) {
    return { file };
  }
  try {
    const cached = await fetchParquetPageReads(file, ranges, signal, !!release);
    if (!cached.length) {
      release?.();
      return { file };
    }
    return {
      file: prefetchedParquetRanges(file, cached, signal, !!release),
      close() {
        cached.length = 0;
        release?.();
      },
    };
  } catch (error) {
    release?.();
    throw error;
  }
}

function validateCachedRange(
  file: BufferRangeFile,
  start: number,
  length: number,
): void {
  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(length) ||
    start < 0 ||
    length < 0 ||
    length > file.size - start
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet byte range');
  }
}

export function parquetRangeCache(
  file: BufferRangeFile,
  offset: number,
  suffix: Buffer,
) {
  if (suffix.length !== file.size - offset) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Unexpected Parquet suffix byte count',
    );
  }
  const tail = { offset, bytes: suffix };
  const dictionaries: CachedRange[] = [];
  let dictionaryBytes = 0;
  return {
    size: file.size,
    async read(
      start: number,
      length: number,
      signal?: AbortSignal,
    ): Promise<Buffer> {
      signal?.throwIfAborted();
      validateCachedRange(file, start, length);
      if (length === 0) {
        return Buffer.alloc(0);
      }
      const end = start + length;
      const prefix =
        start >= tail.offset
          ? tail
          : dictionaries.find(
              (range) =>
                range.offset <= start &&
                start < range.offset + range.bytes.length,
            );
      const suffix =
        end > tail.offset
          ? tail
          : dictionaries.find(
              (range) =>
                range.offset < end && end <= range.offset + range.bytes.length,
            );
      if (!prefix && !suffix) {
        return file.read(start, length, signal);
      }

      const prefixEnd = prefix
        ? Math.min(end, prefix.offset + prefix.bytes.length)
        : start;
      const suffixStart = suffix ? Math.max(prefixEnd, suffix.offset) : end;
      const output = Buffer.allocUnsafeSlow(length);
      if (prefix) {
        prefix.bytes.copy(
          output,
          0,
          start - prefix.offset,
          prefixEnd - prefix.offset,
        );
      }
      if (suffix && suffixStart < end) {
        suffix.bytes.copy(
          output,
          suffixStart - start,
          suffixStart - suffix.offset,
          end - suffix.offset,
        );
      }
      if (prefixEnd < suffixStart) {
        const middle = await file.read(
          prefixEnd,
          suffixStart - prefixEnd,
          signal,
        );
        if (middle.length !== suffixStart - prefixEnd) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'Unexpected Parquet byte count',
          );
        }
        middle.copy(output, prefixEnd - start);
      }
      return output;
    },
    rememberDictionary(start: number, bytes: Uint8Array): void {
      const length = Math.min(bytes.length, tail.offset - start);
      if (
        length <= 0 ||
        length > dictionaryBudget ||
        dictionaries.some(
          (range) => range.offset === start && range.bytes.length === length,
        )
      ) {
        return;
      }
      while (
        dictionaryBytes + length > dictionaryBudget ||
        dictionaries.length === dictionaryLimit
      ) {
        const oldest = dictionaries.shift();
        if (!oldest) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Missing Parquet dictionary cache entry',
          );
        }
        dictionaryBytes -= oldest.bytes.length;
      }
      dictionaries.push({
        offset: start,
        bytes: Buffer.from(bytes.subarray(0, length)),
      });
      dictionaryBytes += length;
    },
  };
}
