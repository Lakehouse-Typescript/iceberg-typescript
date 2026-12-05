import type { ScanSourceTask } from '../planning/index.js';
import type { RowBatch } from '../../rows/batches.js';
import type { PreparedTask, ScanTaskPlan } from './types.js';
import { ReadAheadDemand } from '../../io/read/ahead-budget.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  localParquetReadAheadBytes, smallParquetRangeBytes,
} from '../../io/read/projection.js';
import { isBuiltInLocalRangeRead } from '../../io/local/file-io.js';
import { FileContent } from '../../manifests/wire.js';
import { prefersRangeReadAhead } from '../planning/options.js';

// A full window holds at most 512 KiB of encoded small files.
const defaultSmallFileConcurrency = 32;

type PrepareTask<T, Task extends ScanSourceTask> = (
  task: Task, demand?: ReadAheadDemand,
) => Promise<PreparedTask<T, Task>>;

interface TaskReadAhead {
  controller: AbortController;
  signal: AbortSignal;
  limit(): number;
  smallFileConcurrency?: number;
  remaining?(): number;
  trackDemand: boolean;
  smallFileIO: FileIO | undefined;
}

/**
 * Prepares tasks in plan order. With read-ahead, it also prepares upcoming
 * Parquet tasks and reads their
 * first batch while earlier tasks are consumed. Closing the generator aborts
 * read-ahead and closes the
 * batches it opened.
 */
export function preparedTasks<T, Task extends ScanSourceTask>(
  tasks: ScanTaskPlan<Task>,
  prepare: PrepareTask<T, Task>,
  readAhead: TaskReadAhead | undefined,
): AsyncGenerator<PreparedTask<T, Task>, void, unknown> {
  return readAhead
    ? prefetchTasks(tasks, prepare, readAhead)
    : serialTasks(tasks, prepare);
}

async function* serialTasks<T, Task extends ScanSourceTask>(
  tasks: ScanTaskPlan<Task>, prepare: PrepareTask<T, Task>,
): AsyncGenerator<PreparedTask<T, Task>, void, unknown> {
  if (Symbol.asyncIterator in tasks) {
    for await (const task of tasks) {
      yield await prepare(task);
    }
    return;
  }
  for (const task of tasks) {
    yield await prepare(task);
  }
}

function prefetchDemand(
  { signal, trackDemand }: TaskReadAhead, capture: boolean, first: boolean,
): ReadAheadDemand | undefined {
  if (!trackDemand || (first && !capture)) {
    return;
  }
  const demand = new ReadAheadDemand(signal, capture);
  if (first) {
    demand.request();
  }
  return demand;
}

async function* prefetchTasks<T, Task extends ScanSourceTask>(
  tasks: ScanTaskPlan<Task>,
  prepare: PrepareTask<T, Task>,
  readAhead: TaskReadAhead,
): AsyncGenerator<PreparedTask<T, Task>, void, unknown> {
  async function prefetch(task: Task, demand?: ReadAheadDemand) {
    const read = await prepare(task, demand);
    return { read, first: await read.batches?.next() };
  }

  const pending: {
    demand: ReadAheadDemand | undefined;
    rows: bigint;
    small: boolean;
    result: Promise<Awaited<ReturnType<typeof prefetch>> | { error: unknown }>;
  }[] = [];
  const source = Symbol.asyncIterator in tasks
    ? tasks[Symbol.asyncIterator]()
    : tasks[Symbol.iterator]();
  let barrier: Task | undefined;
  let done = false;
  let coveredRows = 0n;
  const { limit, remaining, smallFileIO, smallFileConcurrency } = readAhead;
  function needsMore(): boolean {
    const capacity = smallFileIO && pending.every(({ small }) => small)
      ? smallFileConcurrency ?? defaultSmallFileConcurrency
      : limit();
    return pending.length < capacity &&
      (!remaining || coveredRows < BigInt(remaining()));
  }
  try {
    for (;;) {
      // Only Parquet tasks read ahead. Scheduling pauses at a task in another
      // format until it is reached.
      while ((!done || barrier) && needsMore()) {
        const step: IteratorResult<Task, unknown> |
          Promise<IteratorResult<Task, unknown>> =
          barrier ? { done: false, value: barrier } : source.next();
        barrier = undefined;
        const next = step instanceof Promise ? await step : step;
        if (next.done) {
          done = true;
          break;
        }
        const task = next.value;
        if (task.file.format !== 'PARQUET') {
          barrier = task;
          break;
        }
        const capture = smallFileIO !== undefined &&
          smallParquetTask(smallFileIO, task);
        // Keep delete reads within the regular concurrency limit.
        const small = capture && task.deletes.length === 0;
        if (!small && pending.length >= limit()) {
          barrier = task;
          break;
        }
        const demand = prefetchDemand(readAhead, capture, pending.length === 0);
        const rows = remaining && knownTaskSize(task)
          ? task.file.recordCount
          : 0n;
        coveredRows += rows;
        pending.push({
          demand,
          rows,
          small,
          result: prefetch(task, demand).catch((error: unknown) => ({ error })),
        });
      }
      const [scheduled] = pending;
      if (!scheduled) {
        if (!barrier) {
          return;
        }
        yield await prepare(barrier);
        barrier = undefined;
        continue;
      }
      scheduled.demand?.request();
      const result = await scheduled.result;
      if ('error' in result) {
        throw result.error;
      }
      const { read } = result;
      yield read.batches && result.first
        ? { ...read, batches: prependBatch(result, read.batches) }
        : read;
      pending.shift();
      coveredRows -= scheduled.rows;
    }
  } finally {
    if (pending.length) {
      readAhead.controller.abort();
      await Promise.allSettled(
        pending.map(async ({ result: scheduled }) => {
          const result = await scheduled;
          if ('read' in result) {
            await result.read.batches?.return(undefined);
          }
        }),
      );
    }
    await source.return?.();
  }
}

function smallParquetTask(io: FileIO, task: ScanSourceTask): boolean {
  const { file } = task;
  const local = isBuiltInLocalRangeRead(io);
  return !task.range && !task.residual &&
    task.deletes.every(({ file }) =>
      file.format === 'PUFFIN' || (
        file.content === FileContent.PositionDeletes &&
        file.format === 'PARQUET' && file.keyMetadata == null
      ),
    ) &&
    !file.columnFiles?.length &&
    file.keyMetadata == null && file.fileSize >= 12n &&
    file.fileSize <= (local ? localParquetReadAheadBytes :
      smallParquetRangeBytes) &&
    (prefersRangeReadAhead(io, file.path) || local);
}

function knownTaskSize(task: ScanSourceTask): boolean {
  return !task.range && !task.residual && !task.deletes.length;
}

async function* prependBatch(
  prefetched: { first: IteratorResult<RowBatch, unknown> | undefined },
  batches: AsyncGenerator<RowBatch, void, unknown>,
): AsyncGenerator<RowBatch, void, unknown> {
  let { first } = prefetched;
  prefetched.first = undefined;
  if (!first || first.done) {
    return;
  }
  yield first.value;
  first = undefined;
  yield* batches;
}
