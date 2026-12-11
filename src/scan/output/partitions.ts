import { addAbortListener } from 'node:events';
import { access } from 'node:fs/promises';
import { availableParallelism } from 'node:os';
import { isMainThread, Worker } from 'node:worker_threads';
import { IcebergError, withIcebergErrorCode } from '../../errors.js';
import type { IcebergErrorCode } from '../../errors.js';
import { serializeTableMetadata } from '../../metadata/index.js';
import type { IcebergTable } from '../../table/iceberg-table.js';
import type {
  ColumnPartitionObservers,
  ColumnScanOptions,
} from '../planning/options.js';
import type { ScanPlanReport } from '../metadata/metrics.js';
import { splitScanTasks } from '../planning/splits.js';
import type { FileScanTask } from '../planning/index.js';
import { bytesPerMebibyteBigInt } from '../../units/bytes.js';

export interface ColumnPartitionJob {
  readonly location: string;
  readonly metadata: string;
  readonly options: ColumnScanOptions<object>;
  readonly tasks: readonly FileScanTask[];
  readonly program: string;
  readonly input: unknown;
  readonly observe?: {
    readonly reads: boolean;
    readonly dataFiles: boolean;
    readonly rows: boolean;
  };
}

interface ColumnPartitionResult {
  readonly value: unknown;
  readonly reads?: readonly (readonly [path: string, bytes: number])[];
  readonly dataFiles?: readonly string[];
  readonly rows?: bigint;
}

export type ColumnPartitionReply = ColumnPartitionResult |
  { error: Error; code?: IcebergErrorCode };

let running = false;

interface ColumnWorker {
  readonly worker: Worker;
  idle?: NodeJS.Timeout;
  complete?(reply: ColumnPartitionReply): void;
  fail?(error: unknown): void;
}

const idleWorkers = new Set<ColumnWorker>();

function discard(slot: ColumnWorker): Promise<number> {
  idleWorkers.delete(slot);
  clearTimeout(slot.idle);
  return slot.worker.terminate();
}

function acquireWorker(): ColumnWorker {
  for (const slot of idleWorkers) {
    idleWorkers.delete(slot);
    clearTimeout(slot.idle);
    slot.worker.ref();
    return slot;
  }
  const execArgv = process.execArgv.filter((value) => value === '--no-addons');
  const worker = new Worker(
    new URL('./partition-worker.js', import.meta.url), {
      execArgv,
      // Concurrent scans allocate short-lived batches in each isolate.
      resourceLimits: { maxYoungGenerationSizeMb: 24 },
    },
  );
  const slot: ColumnWorker = { worker };
  worker.on('message', (reply: ColumnPartitionReply) => slot.complete?.(reply));
  worker.on('error', (error) => slot.fail?.(error));
  worker.on('exit', () => {
    idleWorkers.delete(slot);
    clearTimeout(slot.idle);
    slot.fail?.(new IcebergError(
      'INTERNAL_ERROR', 'Column partition worker exited without a result',
    ));
  });
  return slot;
}

function runPartition(
  job: ColumnPartitionJob,
  signal: AbortSignal | undefined,
): Promise<ColumnPartitionResult> {
  const slot = acquireWorker();
  let reusable = false;
  let abort: Disposable | undefined;
  const result = new Promise<ColumnPartitionResult>((resolve, reject) => {
    slot.complete = (reply) => {
      if ('error' in reply) {
        reject(reply.code ? withIcebergErrorCode(reply.error, reply.code)
          : reply.error);
      } else if (signal?.aborted) {
        reject(signal.reason);
      } else {
        reusable = true;
        resolve(reply);
      }
    };
    slot.fail = reject;
    signal?.throwIfAborted();
    abort = signal && addAbortListener(signal, () => reject(signal.reason));
    slot.worker.postMessage(job);
  });
  return result.finally(async () => {
    abort?.[Symbol.dispose]();
    delete slot.complete;
    delete slot.fail;
    if (reusable) {
      idleWorkers.add(slot);
      slot.worker.unref();
      slot.idle = setTimeout(() => {
        void discard(slot).catch(() => {});
      }, 15_000).unref();
    } else {
      await discard(slot);
    }
  });
}

function supportsLocalColumnPartitions(
  options: ColumnScanOptions<object>,
): boolean {
  return !(options.limit !== undefined ||
    options.functions || options.filter || options.encryption ||
    options.orc || options.readLimits || options.readObserver ||
    options.dataFileObserver || options.metricsReporter ||
    options.executionMetricsReporter);
}

type ColumnPartitionTable = Pick<IcebergTable, 'metadata' | 'planFiles'>;

export function runLocalColumnPartitions<Result>(
  table: ColumnPartitionTable,
  location: string,
  options: ColumnScanOptions<object>,
  program: URL,
  input: unknown,
  observers?: ColumnPartitionObservers,
): Promise<readonly Result[] | undefined>;
export async function runLocalColumnPartitions(
  table: ColumnPartitionTable,
  location: string,
  options: ColumnScanOptions<object>,
  program: URL,
  input: unknown,
  observers?: ColumnPartitionObservers,
): Promise<readonly unknown[] | undefined> {
  const processors = availableParallelism();
  if (
    running || !isMainThread || process.permission || processors < 2 ||
    !supportsLocalColumnPartitions(options) || program.protocol !== 'file:'
  ) {
    return;
  }
  const { signal, ...settings } = options;
  signal?.throwIfAborted();
  if (!await access(program).then(() => true, () => false)) {
    return;
  }
  signal?.throwIfAborted();
  let report: ScanPlanReport | undefined;
  const files = await table.planFiles({
    ...settings,
    ignoreResiduals: true,
    ...(observers?.metricsReporter && {
      metricsReporter: (value) => { report = value; },
    }),
  });
  signal?.throwIfAborted();
  if (files.some(({ file }) => file.format !== 'PARQUET')) {
    return;
  }
  const bytes = files.reduce((total, { file }) => total + file.fileSize, 0n);
  if (bytes < 32n * bytesPerMebibyteBigInt) {
    return;
  }
  const concurrency = Math.min(
    bytes >= 128n * bytesPerMebibyteBigInt ? 12 : 6, processors,
  );
  const tasks = splitScanTasks(files, bytes / BigInt(concurrency));
  const count = Math.min(tasks.length, concurrency);
  if (running || count < 2) {
    return;
  }
  const jobs: Promise<ColumnPartitionResult>[] = [];
  const observe = observers && {
    reads: observers.readObserver !== undefined,
    dataFiles: observers.dataFileObserver !== undefined,
    rows: observers.partitionRows !== undefined,
  };
  const metadata = serializeTableMetadata(table.metadata).contents;
  const cancel = new AbortController();
  const scoped = signal
    ? AbortSignal.any([signal, cancel.signal]) : cancel.signal;
  running = true;
  try {
    for (let index = 0; index < count; index++) {
      const start = Math.floor(index * tasks.length / count);
      const end = Math.floor((index + 1) * tasks.length / count);
      jobs.push(runPartition({
        location, metadata, options: settings,
        tasks: tasks.slice(start, end), program: program.href, input,
        ...(observe && { observe }),
      }, scoped));
    }
    const results = await Promise.all(jobs);
    if (report) {
      await observers?.metricsReporter?.(report);
    }
    scoped.throwIfAborted();
    return results.map(({ value, reads, dataFiles, rows }) => {
      for (const [path, bytes] of reads ?? []) {
        observers?.readObserver?.(path, bytes);
      }
      for (const path of dataFiles ?? []) {
        observers?.dataFileObserver?.(path);
      }
      if (rows !== undefined) {
        observers?.partitionRows?.(rows);
      }
      return value;
    });
  } finally {
    cancel.abort();
    await Promise.allSettled(jobs);
    running = false;
  }
}
