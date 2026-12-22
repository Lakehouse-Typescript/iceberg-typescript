import { availableParallelism } from 'node:os';
import { isMainThread, Worker } from 'node:worker_threads';
import { encodeColumnFragment } from './fragments.js';
import type {
  ColumnFragment,
  ColumnFragmentInput,
  EncodedParquetPartition,
  ParquetWriteJob,
  ParquetWriteResult,
} from './fragments.js';

interface WriterThread {
  worker: Worker;
  ready: boolean;
  resolve?: ((value: ParquetWriteResult | undefined) => void) | undefined;
}

export const parquetWriteWorkerCapacity = isMainThread
  ? Math.min(3, availableParallelism() - 1)
  : 0;
const workers: WriterThread[] = [];
let unavailable = false;
let startingGroupWorkers = false;
const workerStateWaiters = new Set<() => void>();

function notifyWorkerState(): void {
  for (const resolve of workerStateWaiters) {
    resolve();
  }
  workerStateWaiters.clear();
}

export function hasIdleParquetWriteWorkers(requested: number): boolean {
  if (parquetWriteWorkerCapacity <= 0) {
    return false;
  }
  const limit = Math.min(requested, parquetWriteWorkerCapacity);
  while (!unavailable && workers.length < limit) {
    let worker: Worker;
    try {
      worker = new Worker(
        new URL('./worker.js', import.meta.url),
      );
    } catch {
      unavailable = true;
      break;
    }
    const slot: WriterThread = { worker, ready: false };
    workers.push(slot);
    // Keep startup alive until the worker reports readiness.
    worker.on(
      'message',
      (message: ParquetWriteResult | { ready: true } | undefined) => {
        if (message && 'ready' in message) {
          slot.ready = true;
          worker.unref();
          notifyWorkerState();
          return;
        }
        const resolve = slot.resolve;
        slot.resolve = undefined;
        worker.unref();
        resolve?.(message);
        notifyWorkerState();
      },
    );
    worker.on('error', () => {
      if (!slot.ready) {
        unavailable = true;
      }
      slot.ready = false;
      notifyWorkerState();
    });
    worker.on('exit', () => {
      const index = workers.indexOf(slot);
      workers.splice(index, 1);
      slot.resolve?.(undefined);
      notifyWorkerState();
    });
  }
  return workers.some((slot) => slot.ready && !slot.resolve);
}

export async function waitForIdleParquetWriteWorkers(
  requested: number,
): Promise<boolean> {
  const limit = Math.min(requested, parquetWriteWorkerCapacity);
  if (limit < 1) {
    return false;
  }
  hasIdleParquetWriteWorkers(limit);
  const idleCount = () =>
    workers.filter((slot) => slot.ready && !slot.resolve).length;
  while (!unavailable && idleCount() < limit) {
    await new Promise<void>((resolve) => workerStateWaiters.add(resolve));
    if (!unavailable && workers.length < limit) {
      hasIdleParquetWriteWorkers(limit);
    }
  }
  return idleCount() > 0;
}

function send(
  slot: WriterThread,
  input: ParquetWriteJob,
  buffers: readonly ArrayBuffer[],
): Promise<ParquetWriteResult | undefined> {
  return new Promise((resolve) => {
    slot.resolve = resolve;
    slot.worker.ref();
    try {
      slot.worker.postMessage(input, buffers);
    } catch {
      slot.resolve = undefined;
      slot.worker.unref();
      resolve(undefined);
    }
  });
}

function copyInt32Column(
  { name, data }: ColumnFragmentInput['columns'][number],
  count: number,
) {
  if (data instanceof Int32Array && data.length >= count) {
    return { name, data: data.slice(0, count) };
  }
  const values = new Int32Array(count);
  for (let row = 0; row < count; row++) {
    const value = data[row];
    if (typeof value !== 'number' || (value | 0) !== value) {
      return;
    }
    values[row] = value;
  }
  return { name, data: values };
}

export function encodePartitionInWorker(
  prepare: () => ColumnFragmentInput | undefined,
  startWorkers: boolean,
  workerLimit: number,
  copyInt32Columns = true,
): Promise<EncodedParquetPartition | undefined> | undefined {
  if (parquetWriteWorkerCapacity <= 0) {
    return;
  }
  const slot = workers.find(
    (candidate) => candidate.ready && !candidate.resolve,
  );
  if (!slot) {
    if (
      startWorkers &&
      !unavailable &&
      workers.length < workerLimit &&
      !startingGroupWorkers
    ) {
      startingGroupWorkers = true;
      setImmediate(() => {
        startingGroupWorkers = false;
        hasIdleParquetWriteWorkers(workerLimit);
      }).unref();
    }
    return;
  }
  const input = prepare();
  if (!input) {
    return;
  }
  if (!copyInt32Columns) {
    return send(slot, { ...input, fullFile: true }, []).then(
      (result) => (result && 'layout' in result ? result : undefined),
    );
  }
  const columns: ColumnFragmentInput['columns'] = [];
  const buffers: ArrayBuffer[] = [];
  for (const source of input.columns) {
    // Partition buffers are sealed before dispatch, so workers can read them in
    // place.
    const { data } = source;
    if (
      data instanceof Int32Array &&
      data.length >= input.count &&
      data.buffer instanceof SharedArrayBuffer
    ) {
      columns.push(
        data.length === input.count
          ? source
          : { ...source, data: data.subarray(0, input.count) },
      );
      continue;
    }
    const column = copyInt32Column(source, input.count);
    if (!column) {
      return;
    }
    columns.push(column);
    buffers.push(column.data.buffer);
  }
  return send(slot, { ...input, columns, fullFile: true }, buffers).then(
    (result) => (result && 'layout' in result ? result : undefined),
  );
}

export function encodeColumnsInParallel(
  input: ColumnFragmentInput,
): Promise<readonly ColumnFragment[] | undefined> | undefined {
  const { schema, columns, count } = input;
  const ready = workers.filter((slot) => slot.ready && !slot.resolve);
  const jobs = new Map<
    number,
    {
      slot: WriterThread;
      column: ColumnFragmentInput['columns'][number];
      buffer: ArrayBuffer;
    }
  >();
  for (const [index, column] of columns.entries()) {
    const slot = ready[jobs.size];
    if (!slot || jobs.size >= columns.length - 1) {
      break;
    }
    const element = schema[index + 1];
    if (
      element?.type !== 'INT32' ||
      element.repetition_type !== 'REQUIRED' ||
      element.logical_type ||
      element.converted_type
    ) {
      continue;
    }
    const copy = copyInt32Column(column, count);
    if (!copy) {
      return;
    }
    jobs.set(index, { slot, column: copy, buffer: copy.data.buffer });
  }
  if (!jobs.size) {
    return;
  }
  const parts: (ColumnFragment | Promise<ColumnFragment | undefined>)[] = [];
  let localStart = 0;
  const pending = [...jobs].map(([index, { slot, column, buffer }]) => ({
    index,
    fragment: send(slot, { ...input, columns: [column] }, [buffer]).then(
      (result) => (result && 'group' in result ? result : undefined),
    ),
  }));
  for (const { index, fragment } of pending) {
    if (localStart < index) {
      parts.push(
        encodeColumnFragment({
          ...input,
          columns: columns.slice(localStart, index),
        }),
      );
    }
    parts.push(fragment);
    localStart = index + 1;
  }
  if (localStart < columns.length) {
    parts.push(
      encodeColumnFragment({ ...input, columns: columns.slice(localStart) }),
    );
  }
  return Promise.all(parts).then((fragments) =>
    fragments.every((fragment) => fragment !== undefined)
      ? fragments
      : undefined,
  );
}
