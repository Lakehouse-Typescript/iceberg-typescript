import { catalogError } from '../../errors.js';
import { array, string } from '../../../metadata/index.js';
import type { HttpMethod } from '../transport/transport.js';
import type { StorageCredential } from '../types.js';
import { parseStorageCredentials } from '../../../io/locations/credentials.js';
import type { RestFileScanTask } from './types.js';

const deferredTaskConcurrency = 8;
type ScanResult = Record<string, unknown>;

export type PlanningRequest = (
  method: HttpMethod,
  path: string,
  body?: unknown,
  signal?: AbortSignal,
) => Promise<ScanResult>;

async function readDeferredBatch(
  names: readonly string[],
  fetchTask: (task: string, signal: AbortSignal) => Promise<ScanResult>,
  signal: AbortSignal,
): Promise<ScanResult[]> {
  const controller = new AbortController();
  const batchSignal = AbortSignal.any([signal, controller.signal]);
  const fetches = names.map((task) =>
    fetchTask(task, batchSignal).then(
      (value) => ({ value }),
      (error: unknown) => ({ error }),
    ),
  );
  try {
    const results: ScanResult[] = [];
    for (const fetch of fetches) {
      const response = await fetch;
      if ('error' in response) {
        throw response.error;
      }
      results.push(response.value);
    }
    return results;
  } finally {
    controller.abort();
  }
}

interface PlanResultReader {
  result: ScanResult;
  parse(result: ScanResult): RestFileScanTask[];
  requireTaskEndpoint(): void;
  fetchTask(task: string, signal: AbortSignal): Promise<ScanResult>;
  signal: AbortSignal;
  deferTasks?: boolean;
}

export async function readPlanResults({
  result, parse, requireTaskEndpoint, fetchTask, signal, deferTasks = false,
}: PlanResultReader): Promise<{
  tasks: RestFileScanTask[];
  storageCredentials: StorageCredential[];
  deferredTasks?: AsyncIterable<RestFileScanTask, void, unknown>;
  close(): Promise<void>;
}> {
  const tasks: RestFileScanTask[] = [];
  const storageCredentials: StorageCredential[] = [];
  const pending: string[] = [];
  const seen = new Set<string>();
  const controller = new AbortController();
  const deferredSignal = AbortSignal.any([signal, controller.signal]);
  function collect(
    result: ScanResult,
    includeTasks: boolean,
  ): RestFileScanTask[] {
    const parsed = parse(result);
    if (includeTasks) {
      for (const task of parsed) {
        tasks.push(task);
      }
    }
    for (const credential of parseStorageCredentials(
      result['storage-credentials'] ?? [],
    )) {
      storageCredentials.push(credential);
    }
    for (const value of array(
      result['plan-tasks'] ?? [],
      'deferred scan tasks',
    )) {
      const task = string(value, 'deferred scan task');
      if (seen.has(task)) {
        throw catalogError(
          'INVALID_RESPONSE',
          'Repeated deferred scan task',
        );
      }
      seen.add(task);
      pending.push(task);
    }
    return parsed;
  }
  collect(result, true);

  async function* readDeferredTasks(): AsyncGenerator<
    RestFileScanTask, void, unknown
  > {
    let start = 0;
    const batchSize = deferTasks ? 1 : deferredTaskConcurrency;
    try {
      while (start < pending.length) {
        requireTaskEndpoint();
        const names = pending.slice(start, start + batchSize);
        start += names.length;
        const results = await readDeferredBatch(
          names, fetchTask, deferredSignal,
        );
        for (const result of results) {
          deferredSignal.throwIfAborted();
          for (const task of collect(result, false)) {
            yield task;
          }
        }
      }
      deferredSignal.throwIfAborted();
    } finally {
      controller.abort();
    }
  }

  const deferred = readDeferredTasks();
  if (deferTasks) {
    return {
      tasks,
      storageCredentials,
      deferredTasks: deferred,
      close: async () => {
        controller.abort();
        await deferred.return(undefined).catch(() => {});
      },
    };
  }
  for await (const task of deferred) {
    tasks.push(task);
  }
  signal.throwIfAborted();
  return {
    tasks,
    storageCredentials,
    close: async () => {
      controller.abort();
      await deferred.return(undefined).catch(() => {});
    },
  };
}
