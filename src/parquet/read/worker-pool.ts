import { requiredValue } from '../../required-value.js';
import type { ParquetPageLimits } from './limits.js';
import { addAbortListener } from 'node:events';
import { availableParallelism } from 'node:os';
import { isMainThread, Worker } from 'node:worker_threads';
import { withIcebergErrorCode } from '../../errors.js';
import type {
  FlatParquetJob,
  FlatParquetReply,
  WorkerPage,
} from './flat-worker.js';
import {
  parquetPackedInt32Chunk,
  parquetUtf8Chunk,
} from './pages/index.js';
import type { FlatParquetRange } from './pages/index.js';
import type { ColumnData } from '../types.js';
import { parquetUniformBinaryChunk } from './pages/binary.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

interface PendingDecode {
  resolve(pages: ColumnData[] | undefined): void;
  reject(error: unknown): void;
  abort: Disposable | undefined;
  cancelled?: boolean;
}

interface Decoder {
  worker: Worker;
  ready: boolean;
  stopping: boolean;
  pending: PendingDecode | undefined;
  wide: boolean | undefined;
}

const decoders: Decoder[] = [];
const capacity = Math.min(4, availableParallelism() - 1);
const minimumRows = 16_384;
const maximumCells = 2_097_152;
const maximumInputBytes = 8 * bytesPerMebibyte;
let workersUnavailable = false;
let workersEnabled = false;
let startScheduled = false;

function release(decoder: Decoder): PendingDecode | undefined {
  const pending = decoder.pending;
  decoder.pending = undefined;
  pending?.abort?.[Symbol.dispose]();
  decoder.worker.unref();
  return pending;
}

function stop(decoder: Decoder): void {
  decoder.stopping = true;
  decoder.ready = false;
  void decoder.worker.terminate().catch(() => {});
}

function revive(pages: readonly WorkerPage[]): ColumnData[] | undefined {
  const decoded: ColumnData[] = [];
  for (const page of pages) {
    const {
      columnName,
      rowStart,
      rowEnd,
      packedUtf8,
      packedInt32,
      uniformBinary,
      columnData,
      structParentValidity,
    } = page;
    let chunk: ColumnData;
    if (packedUtf8) {
      chunk = parquetUtf8Chunk(columnName, rowStart, rowEnd, packedUtf8);
    } else if (packedInt32) {
      chunk = parquetPackedInt32Chunk(columnName, rowStart, packedInt32);
    } else if (uniformBinary) {
      chunk = parquetUniformBinaryChunk(
        columnName, rowStart, rowEnd, uniformBinary,
      );
    } else {
      chunk = { ...page, columnData: requiredValue(
        columnData,
        "revive columnData value",
      ) };
    }
    if (structParentValidity) {
      chunk.structParentValidity = structParentValidity;
    }
    decoded.push(chunk);
  }
  return decoded;
}

function openDecoder(wide?: boolean): void {
  let worker: Worker;
  try {
    worker = new Worker(new URL('./flat-worker.js', import.meta.url));
  } catch {
    workersUnavailable = true;
    return;
  }
  const decoder: Decoder = {
    worker,
    ready: false,
    stopping: false,
    pending: undefined,
    wide,
  };
  decoders.push(decoder);
  worker.on('message', (reply: FlatParquetReply) => {
    if (decoder.stopping) {
      return;
    }
    if ('ready' in reply) {
      decoder.ready = true;
      return;
    }
    const pending = release(decoder);
    if (!pending || pending.cancelled) {
      return;
    }
    if ('error' in reply) {
      const { error, icebergCode } = reply;
      pending.reject(icebergCode === undefined
        ? error
        : withIcebergErrorCode(error, icebergCode));
    } else {
      pending.resolve(revive(reply.pages));
    }
  });
  worker.on('messageerror', () => {
    release(decoder)?.resolve(undefined);
    stop(decoder);
  });
  // The exit event follows an uncaught worker error.
  worker.on('error', () => {
    if (decoder.ready) {
      decoder.stopping = true;
    }
    decoder.ready = false;
  });
  worker.on('exit', () => {
    if (!decoder.ready && !decoder.stopping) {
      workersUnavailable = true;
    }
    decoders.splice(decoders.indexOf(decoder), 1);
    release(decoder)?.resolve(undefined);
  });
  worker.unref();
}

function eligible(
  ranges: readonly FlatParquetRange[],
  packStrings: boolean,
  rowsPerRange: number,
): boolean {
  if (
    !ranges.length ||
    (ranges.length === 1 && ranges[0]?.column.type === 'INT32')
  ) {
    return false;
  }
  let cells = 0;
  for (const { rowStart, rowEnd, column, element } of ranges) {
    const rows = rowEnd - rowStart;
    if (rows < rowsPerRange) {
      return false;
    }
    if (
      column.type !== 'INT32' &&
      !((column.type === 'INT64' || column.type === 'FLOAT' ||
        column.type === 'DOUBLE') && !element.converted_type &&
        !element.logical_type && (element.repetition_type === 'REQUIRED' ||
          element.repetition_type === 'OPTIONAL')) &&
      !(
        column.type === 'BYTE_ARRAY' &&
        packStrings &&
        (element.converted_type === 'UTF8' ||
          element.logical_type?.type === 'STRING')
      )
    ) {
      return false;
    }
    cells += rows;
    if (cells > maximumCells) {
      return false;
    }
  }
  return true;
}

export function enableParquetWorkers(): void {
  // Wait for another decode before starting a worker.
  workersEnabled = true;
}

function scheduleParquetWorker(requestWorker?: () => void): void {
  if (!workersEnabled) {
    requestWorker?.();
    return;
  }
  if (
    !isMainThread ||
    capacity < 1 ||
    workersUnavailable ||
    decoders.length ||
    startScheduled
  ) {
    return;
  }
  startScheduled = true;
  setImmediate(() => {
    startScheduled = false;
    if (!decoders.length && !workersUnavailable) {
      openDecoder();
    }
  }).unref();
}

export function decodeFlatParquetInWorker(
  bytes: Uint8Array,
  start: number,
  ranges: readonly FlatParquetRange[],
  packStrings: boolean,
  signal?: AbortSignal,
  requestWorker?: () => void,
  rowsPerRange = minimumRows,
  pageLimits?: ParquetPageLimits,
): Promise<ColumnData[] | undefined> | undefined {
  if (
    !isMainThread ||
    capacity < 1 ||
    workersUnavailable ||
    bytes.byteLength > maximumInputBytes ||
    !eligible(ranges, packStrings, rowsPerRange)
  ) {
    return;
  }
  signal?.throwIfAborted();
  if (!decoders.length) {
    scheduleParquetWorker(requestWorker);
    return;
  }
  const wide = rowsPerRange < minimumRows;
  // Keep wide groups from competing for every worker used by large runs.
  const separateLanes = capacity >= 3;
  if (
    wide &&
    separateLanes &&
    decoders.some((candidate) => candidate.wide && candidate.pending)
  ) {
    return;
  }
  const lane = separateLanes
    ? decoders.filter(
        (candidate) => candidate.wide === undefined || candidate.wide === wide,
      )
    : decoders;
  const idle = (candidate: Decoder) => candidate.ready && !candidate.pending;
  const decoder = lane.find(idle) ?? decoders.find(idle);
  if (!decoder) {
    let limit: number;
    if (separateLanes) {
      if (wide) {
        limit = 1;
      } else {
        limit = capacity - 1;
      }
    } else {
      limit = capacity;
    }
    if (
      decoders.length < capacity &&
      lane.length < limit &&
      lane.every((candidate) => candidate.ready || candidate.stopping)
    ) {
      openDecoder(wide);
    }
    return;
  }
  decoder.wide = wide;
  // Retain the input for synchronous fallback and leave the range reader's
  // buffers attached.
  const offset = ranges[0]?.offset ?? start;
  const end = ranges.at(-1)?.end ?? start + bytes.byteLength;
  const copied = new Uint8Array(bytes.subarray(offset - start, end - start))
    .buffer;
  return new Promise((resolve, reject) => {
    const abort =
      signal &&
      addAbortListener(signal, () => {
        const pending = decoder.pending;
        if (!pending) {
          return;
        }
        // Reject immediately, but keep the worker busy until native
        // decompression has returned.
        pending.cancelled = true;
        pending.reject(signal.reason);
      });
    decoder.pending = { resolve, reject, abort };
    decoder.worker.ref();
    try {
      decoder.worker.postMessage(
        {
          bytes: copied,
          start: offset,
          ranges,
          packStrings,
          pageLimits,
        } satisfies FlatParquetJob,
        [copied],
      );
    } catch {
      release(decoder)?.resolve(undefined);
    }
  });
}
