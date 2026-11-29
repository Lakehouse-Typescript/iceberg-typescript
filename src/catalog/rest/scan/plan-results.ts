import { IcebergError } from '../../../errors.js';
import { array, string } from '../../../metadata/index.js';
import type { HttpMethod } from '../transport/transport.js';
import type { StorageCredential } from '../types.js';
import { parseStorageCredentials } from '../../../io/credentials.js';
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
  collect: (result: ScanResult) => void,
): Promise<void> {
  const controller = new AbortController();
  const batchSignal = AbortSignal.any([signal, controller.signal]);
  const fetches = names.map((task) =>
    fetchTask(task, batchSignal).then(
      (value) => ({ value }),
      (error: unknown) => ({ error }),
    ),
  );
  try {
    for (const fetch of fetches) {
      const response = await fetch;
      if ('error' in response) {
        throw response.error;
      }
      collect(response.value);
    }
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
}

export async function readPlanResults({
  result, parse, requireTaskEndpoint, fetchTask, signal,
}: PlanResultReader): Promise<{
  tasks: RestFileScanTask[];
  storageCredentials: StorageCredential[];
}> {
  const tasks: RestFileScanTask[] = [];
  const storageCredentials: StorageCredential[] = [];
  const pending: string[] = [];
  const seen = new Set<string>();
  function collect(result: ScanResult): void {
    for (const task of parse(result)) {
      tasks.push(task);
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
        throw new IcebergError(
          'INVALID_RESPONSE',
          'Repeated deferred scan task',
        );
      }
      seen.add(task);
      pending.push(task);
    }
  }
  collect(result);
  for (
    let start = 0;
    start < pending.length;
    start += deferredTaskConcurrency
  ) {
    requireTaskEndpoint();
    await readDeferredBatch(
      pending.slice(start, start + deferredTaskConcurrency),
      fetchTask,
      signal,
      collect,
    );
  }
  signal.throwIfAborted();
  return { tasks, storageCredentials };
}
