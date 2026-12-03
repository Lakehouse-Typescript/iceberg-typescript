import { randomUUID } from 'node:crypto';
import { IcebergError } from '../../errors.js';
import type { DeletedCatalogTabularPurgeResult } from '../../catalog/types.js';
import type {
  CatalogTask,
  CatalogTaskQueue,
  EnqueueCatalogTask,
} from '../../catalog/sql/tasks/index.js';
import {
  defaultTaskLeaseMs,
} from '../../catalog/sql/tasks/index.js';

export type CatalogTaskProcessor = (
  task: CatalogTask,
  signal: AbortSignal,
) => unknown | Promise<unknown>;

export interface CatalogTaskWorkerOptions {
  workerId?: string;
  leaseMs?: number;
  pollIntervalMs?: number;
  /**
   * Finish after this long without a ready task. Omit for a continuous worker.
   */
  idleTimeoutMs?: number;
  signal?: AbortSignal;
  taskTypes?: readonly string[];
  onTaskSuccess?: (
    task: CatalogTask,
    result: unknown,
  ) => EnqueueCatalogTask | undefined | Promise<EnqueueCatalogTask | undefined>;
  onTaskError?: (task: CatalogTask, error: unknown) => void | Promise<void>;
}

export interface DeletedTabularPurgeWorkerCatalog extends CatalogTaskQueue {
  purgeExpiredDeletedTabulars(
    limit?: number,
  ): Promise<DeletedCatalogTabularPurgeResult>;
}

const defaultPollIntervalMs = 1000;

export async function runCatalogTaskWorker(
  queue: CatalogTaskQueue,
  processTask: CatalogTaskProcessor,
  options: CatalogTaskWorkerOptions = {},
): Promise<void> {
  const workerId = options.workerId ?? randomUUID();
  const leaseMs = options.leaseMs ?? defaultTaskLeaseMs;
  const pollIntervalMs = options.pollIntervalMs ?? defaultPollIntervalMs;
  const idleTimeoutMs = options.idleTimeoutMs;
  validateOptions(
    workerId, leaseMs, pollIntervalMs, idleTimeoutMs, processTask,
  );
  const externalSignal = options.signal;
  let idleSince: number | undefined;
  while (!externalSignal?.aborted) {
    const task = await queue.claimTask(
      workerId, leaseMs, Date.now(), options.taskTypes,
    );
    if (!task) {
      if (idleTimeoutMs === undefined) {
        await waitForTask(pollIntervalMs, externalSignal);
        continue;
      }
      idleSince ??= Date.now();
      const remaining = idleTimeoutMs - (Date.now() - idleSince);
      if (remaining <= 0) {
        return;
      }
      await waitForTask(
        Math.min(pollIntervalMs, remaining), externalSignal,
      );
      continue;
    }
    idleSince = undefined;
    await runTask(queue, task, workerId, leaseMs, processTask, options);
  }
}

export function runDeletedTabularPurgeWorker(
  catalog: DeletedTabularPurgeWorkerCatalog,
  options: CatalogTaskWorkerOptions = {},
): Promise<void> {
  return runCatalogTaskWorker(catalog, async (task) => {
    if (task.type !== 'deleted-tabular.purge-expired') {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE', 'Unsupported catalog maintenance task',
      );
    }
    const payload = task.payload;
    const limit = payload && typeof payload === 'object' &&
      'limit' in payload ? payload.limit : 100;
    if (typeof limit !== 'number' || !Number.isSafeInteger(limit) ||
        limit < 1 || limit > 1000) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Invalid deleted tabular purge task',
      );
    }
    const result = await catalog.purgeExpiredDeletedTabulars(limit);
    if (result.failed > 0) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Expired deleted object cleanup failed for ' + result.failed + ' items',
      );
    }
    return result;
  }, {
    ...options,
    taskTypes: ['deleted-tabular.purge-expired'],
  });
}

async function runTask(
  queue: CatalogTaskQueue,
  task: CatalogTask,
  workerId: string,
  leaseMs: number,
  processTask: CatalogTaskProcessor,
  options: CatalogTaskWorkerOptions,
): Promise<void> {
  const controller = new AbortController();
  const signal = options.signal
    ? AbortSignal.any([options.signal, controller.signal])
    : controller.signal;
  let heartbeatPending = false;
  let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  if (options.signal?.aborted) {
    controller.abort(options.signal.reason);
  } else if (leaseMs >= 3000) {
    heartbeatTimer = setInterval(() => {
      if (heartbeatPending || signal.aborted) {
        return;
      }
      heartbeatPending = true;
      void Promise.resolve(
        queue.heartbeatTask(task.id, workerId, leaseMs),
      ).then((renewed) => {
        if (!renewed) {
          controller.abort(new IcebergError(
            'COMMIT_CONFLICT', 'Catalog task lease was lost',
          ));
        }
      }).catch((error: unknown) => {
        controller.abort(error);
      }).finally(() => {
        heartbeatPending = false;
      });
    }, Math.max(1000, Math.floor(leaseMs / 3)));
  }
  try {
    const result = await processTask(task, signal);
    const nextTask = await options.onTaskSuccess?.(task, result);
    if (nextTask && queue.completeTaskAndEnqueueTask) {
      await queue.completeTaskAndEnqueueTask(
        task.id, workerId, result, nextTask,
      );
    } else {
      const completed = await queue.completeTask(task.id, workerId, result);
      if (completed && nextTask) {
        await queue.enqueueTask(nextTask);
      }
    }
  } catch (error) {
    try {
      await queue.failTask(task.id, workerId, error);
    } catch {
      // The lease allows another worker to retry after a storage outage.
    }
    await options.onTaskError?.(task, error);
  } finally {
    if (heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
    }
  }
}

function validateOptions(
  workerId: string,
  leaseMs: number,
  pollIntervalMs: number,
  idleTimeoutMs: number | undefined,
  processTask: CatalogTaskProcessor,
): void {
  if (
    typeof workerId !== 'string' || !workerId.trim() ||
    !Number.isSafeInteger(leaseMs) || leaseMs < 1000 ||
    leaseMs > 24 * 60 * 60 * 1000 ||
    !Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 10 ||
    pollIntervalMs > 60_000 ||
    (idleTimeoutMs !== undefined && (
      !Number.isSafeInteger(idleTimeoutMs) || idleTimeoutMs < 1000 ||
      idleTimeoutMs > 24 * 60 * 60 * 1000
    )) ||
    typeof processTask !== 'function'
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid catalog task worker options',
    );
  }
}

function waitForTask(
  delayMs: number,
  signal: AbortSignal | undefined,
): Promise<void> {
  if (signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    let timer: ReturnType<typeof setTimeout>;
    const abort = () => {
      clearTimeout(timer);
      finish();
    };
    const finish = () => {
      if (signal) {
        signal.removeEventListener('abort', abort);
      }
      resolve();
    };
    timer = setTimeout(finish, delayMs);
    signal?.addEventListener('abort', abort, { once: true });
  });
}
