import { randomUUID } from 'node:crypto';
import { catalogError } from '../errors.js';
import { catalogPage, decodeCatalogPageToken } from './page-token.js';

export type CatalogTaskStatus =
  | 'queued'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'cancelled';

export interface CatalogTask {
  id: string;
  catalogName: string;
  type: string;
  status: CatalogTaskStatus;
  payload: unknown;
  result?: unknown;
  error?: string;
  attempts: number;
  maxAttempts: number;
  availableAt: number;
  createdAt: number;
  updatedAt: number;
  workerId?: string;
  leaseExpiresAt?: number;
}

export interface EnqueueCatalogTask {
  type: string;
  payload?: unknown;
  availableAt?: number;
  maxAttempts?: number;
  dedupeKey?: string;
}

export interface CatalogTaskPage {
  values: readonly CatalogTask[];
  nextPageToken: string | null;
}

export interface CatalogTaskPageOptions {
  pageToken: string;
  pageSize: number;
  status?: CatalogTaskStatus;
}

export interface CatalogTaskTypeStats {
  type: string;
  queued: number;
  ready: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  oldestReadyAt?: number;
}

export interface CatalogTaskQueueStats {
  catalogName: string;
  sampledAt: number;
  queued: number;
  ready: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  oldestReadyAt?: number;
  byType: readonly CatalogTaskTypeStats[];
}

export interface CatalogTaskQueue {
  enqueueTask(
    task: EnqueueCatalogTask,
  ): Promise<{ task: CatalogTask; created: boolean }>;
  listTasksPage(options: CatalogTaskPageOptions): Promise<CatalogTaskPage> |
    CatalogTaskPage;
  getTask(taskId: string): Promise<CatalogTask | undefined> |
    CatalogTask | undefined;
  claimTask(
    workerId: string,
    leaseMs?: number,
    now?: number,
    taskTypes?: readonly string[],
  ): Promise<CatalogTask | undefined> | CatalogTask | undefined;
  getLatestTaskByDedupeKey?(
    dedupeKey: string,
  ): Promise<CatalogTask | undefined> | CatalogTask | undefined;
  getTaskQueueStats?(): Promise<CatalogTaskQueueStats> |
    CatalogTaskQueueStats;
  heartbeatTask(
    taskId: string,
    workerId: string,
    leaseMs?: number,
  ): Promise<boolean> | boolean;
  completeTask(
    taskId: string,
    workerId: string,
    result?: unknown,
  ): Promise<boolean> | boolean;
  completeTaskAndEnqueueTask?(
    taskId: string,
    workerId: string,
    result: unknown,
    nextTask: EnqueueCatalogTask,
  ): Promise<boolean> | boolean;
  failTask(
    taskId: string,
    workerId: string,
    error: unknown,
  ): Promise<boolean> | boolean;
  cancelTask(taskId: string): Promise<boolean> | boolean;
}

export const defaultTaskAttempts = 10;
export const defaultTaskLeaseMs = 60_000;
export const defaultTaskPageSize = 100;

const maxTaskPageSize = 1000;
const maxTaskAttempts = 100;
const maxTaskLeaseMs = 24 * 60 * 60 * 1000;
const maxTaskTypeLength = 128;
const maxTaskWorkerIdLength = 200;
const maxTaskDedupeKeyLength = 200;
const maxTaskErrorLength = 2048;

export function newCatalogTaskId(): string {
  return randomUUID();
}

export function serializeTaskJson(value: unknown, label: string): string {
  try {
    const encoded = JSON.stringify(value ?? null);
    if (encoded !== undefined) {
      return encoded;
    }
  } catch (cause) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label, { cause });
  }
  throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
}

export function parseTaskJson(value: unknown, label: string): unknown {
  if (typeof value !== 'string') {
    throw catalogError('INVALID_METADATA', 'Invalid task ' + label);
  }
  try {
    return JSON.parse(value);
  } catch (cause) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid task ' + label, { cause },
    );
  }
}

export function catalogTaskRow(
  row: Record<string, unknown>,
): CatalogTask {
  const status = row.task_status;
  if (
    status !== 'queued' && status !== 'running' &&
    status !== 'succeeded' && status !== 'failed' && status !== 'cancelled'
  ) {
    throw catalogError('INVALID_METADATA', 'Invalid catalog task status');
  }
  const result: CatalogTask = {
    id: taskString(row.task_id, 'ID'),
    catalogName: taskString(row.catalog_name, 'catalog name'),
    type: taskString(row.task_type, 'type'),
    status,
    payload: parseTaskJson(row.payload_json, 'payload'),
    attempts: taskInteger(row.attempts, 'attempt count'),
    maxAttempts: taskInteger(row.max_attempts, 'maximum attempt count'),
    availableAt: taskInteger(row.available_at_ms, 'availability time'),
    createdAt: taskInteger(row.created_at_ms, 'creation time'),
    updatedAt: taskInteger(row.updated_at_ms, 'update time'),
  };
  if (row.result_json !== null && row.result_json !== undefined) {
    result.result = parseTaskJson(row.result_json, 'result');
  }
  if (row.error_message !== null && row.error_message !== undefined) {
    result.error = taskString(row.error_message, 'error');
  }
  if (row.worker_id !== null && row.worker_id !== undefined) {
    result.workerId = taskString(row.worker_id, 'worker ID');
  }
  if (row.lease_expires_at_ms !== null &&
      row.lease_expires_at_ms !== undefined) {
    result.leaseExpiresAt = taskInteger(
      row.lease_expires_at_ms, 'lease expiry',
    );
  }
  return result;
}

export function validateEnqueuedTask(
  input: EnqueueCatalogTask,
  now = Date.now(),
): {
  id: string;
  type: string;
  payload: string;
  availableAt: number;
  maxAttempts: number;
  dedupeKey: string | null;
  createdAt: number;
} {
  if (
    !input || typeof input !== 'object' ||
    typeof input.type !== 'string' ||
    !/^[a-z][a-z0-9.-]*$/u.test(input.type) ||
    input.type.length > maxTaskTypeLength ||
    !Number.isSafeInteger(now) || now < 0
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog task');
  }
  const maxAttempts = input.maxAttempts ?? defaultTaskAttempts;
  const availableAt = input.availableAt ?? now;
  const dedupeKey = input.dedupeKey;
  if (
    !Number.isSafeInteger(maxAttempts) || maxAttempts < 1 ||
    maxAttempts > maxTaskAttempts ||
    !Number.isSafeInteger(availableAt) || availableAt < 0 ||
    (dedupeKey !== undefined && (
      typeof dedupeKey !== 'string' || !dedupeKey.trim() ||
      dedupeKey.length > maxTaskDedupeKeyLength
    ))
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog task');
  }
  return {
    id: newCatalogTaskId(),
    type: input.type,
    payload: serializeTaskJson(input.payload, 'catalog task payload'),
    availableAt,
    maxAttempts,
    dedupeKey: dedupeKey ?? null,
    createdAt: now,
  };
}

export function validateTaskPageOptions(
  options: CatalogTaskPageOptions,
  catalogName: string,
): { after: string; scope: string } {
  if (
    !options || typeof options.pageToken !== 'string' ||
    !Number.isSafeInteger(options.pageSize) || options.pageSize < 1 ||
    options.pageSize > maxTaskPageSize ||
    (options.status !== undefined && !isTaskStatus(options.status))
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid task page request');
  }
  const scope = JSON.stringify([
    catalogName,
    options.status ?? null,
  ]);
  return {
    after: decodeCatalogPageToken(options.pageToken, scope) ?? '',
    scope,
  };
}

export function catalogTaskPage(
  rows: readonly Record<string, unknown>[],
  options: CatalogTaskPageOptions,
  scope: string,
): CatalogTaskPage {
  const page = catalogPage(
    rows.map(catalogTaskRow),
    options.pageSize,
    scope,
    (task) => task.id,
  );
  return page;
}

export function catalogTaskQueueStats(
  rows: readonly Record<string, unknown>[],
  catalogName: string,
  sampledAt = Date.now(),
): CatalogTaskQueueStats {
  if (typeof catalogName !== 'string' || !catalogName ||
      !Number.isSafeInteger(sampledAt) || sampledAt < 0) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid task queue stats');
  }
  const counts = new Map<string, CatalogTaskTypeStats>();
  for (const row of rows) {
    const type = taskString(row.task_type, 'type');
    const status = row.task_status;
    if (!isTaskStatus(status)) {
      throw catalogError('INVALID_METADATA', 'Invalid catalog task status');
    }
    const entry = counts.get(type) ?? {
      type,
      queued: 0,
      ready: 0,
      running: 0,
      succeeded: 0,
      failed: 0,
      cancelled: 0,
    };
    const count = taskInteger(row.task_count, 'task count');
    entry[status] = checkedTaskCount(entry[status] + count);
    const readyCount = taskInteger(row.ready_count, 'ready task count');
    entry.ready = checkedTaskCount(entry.ready + readyCount);
    if (status === 'queued' && row.oldest_ready_at_ms !== null &&
        row.oldest_ready_at_ms !== undefined) {
      entry.oldestReadyAt = Math.min(
        entry.oldestReadyAt ?? Number.MAX_SAFE_INTEGER,
        taskInteger(row.oldest_ready_at_ms, 'oldest ready task time'),
      );
    }
    counts.set(type, entry);
  }
  const byType = [...counts.values()].toSorted((left, right) =>
    left.type.localeCompare(right.type),
  );
  const totals = {
    queued: 0,
    ready: 0,
    running: 0,
    succeeded: 0,
    failed: 0,
    cancelled: 0,
  };
  const statuses: readonly (keyof typeof totals)[] = [
    'queued', 'ready', 'running', 'succeeded', 'failed', 'cancelled',
  ];
  let oldestReadyAt: number | undefined;
  for (const type of byType) {
    for (const status of statuses) {
      totals[status] = checkedTaskCount(totals[status] + type[status]);
    }
    if (type.oldestReadyAt !== undefined) {
      oldestReadyAt = Math.min(
        oldestReadyAt ?? Number.MAX_SAFE_INTEGER,
        type.oldestReadyAt,
      );
    }
  }
  return {
    catalogName,
    sampledAt,
    ...totals,
    ...(oldestReadyAt !== undefined && { oldestReadyAt }),
    byType,
  };
}

export function validateTaskClaim(
  workerId: string,
  leaseMs: number,
  now: number,
): void {
  if (
    typeof workerId !== 'string' || !workerId.trim() ||
    workerId.length > maxTaskWorkerIdLength ||
    !Number.isSafeInteger(leaseMs) || leaseMs < 1000 ||
    leaseMs > maxTaskLeaseMs || !Number.isSafeInteger(now) || now < 0
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid task lease');
  }
}

export function validateTaskTypes(
  taskTypes: readonly string[] | undefined,
): string[] | undefined {
  if (taskTypes === undefined) {
    return;
  }
  if (!isStringArray(taskTypes) || taskTypes.length > 100) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog task types');
  }
  const values = [...new Set(taskTypes)];
  if (values.some((type) =>
    typeof type !== 'string' ||
    !/^[a-z][a-z0-9.-]*$/u.test(type) ||
    type.length > maxTaskTypeLength
  )) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog task types');
  }
  return values;
}

export function validateTaskId(taskId: string): void {
  if (
    typeof taskId !== 'string' ||
    !/^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/iu
      .test(taskId)
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog task ID');
  }
}

export function serializeTaskResult(value: unknown): string {
  return serializeTaskJson(value, 'catalog task result');
}

export function taskErrorMessage(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error);
  return message.slice(0, maxTaskErrorLength) || 'Task failed';
}

export function retryDelayMs(attempts: number): number {
  return Math.min(30_000 * 2 ** Math.max(0, attempts - 1), 3_600_000);
}

export function isTaskStatus(value: unknown): value is CatalogTaskStatus {
  return value === 'queued' || value === 'running' ||
    value === 'succeeded' || value === 'failed' || value === 'cancelled';
}

function taskString(value: unknown, label: string): string {
  if (typeof value !== 'string') {
    throw catalogError('INVALID_METADATA', 'Invalid task ' + label);
  }
  return value;
}

function taskInteger(value: unknown, label: string): number {
  let numeric: number;
  if (typeof value === 'bigint') {
    numeric = Number(value);
  } else if (typeof value === 'string' && /^\d+$/u.test(value)) {
    numeric = Number(value);
  } else if (typeof value === 'number') {
    numeric = value;
  } else {
    throw catalogError('INVALID_METADATA', 'Invalid task ' + label);
  }
  if (!Number.isSafeInteger(numeric) || numeric < 0) {
    throw catalogError('INVALID_METADATA', 'Invalid task ' + label);
  }
  return numeric;
}

function isStringArray(value: unknown): value is readonly string[] {
  if (!Array.isArray(value)) {
    return false;
  }
  const entries: unknown[] = value;
  return entries.every((entry) => typeof entry === 'string');
}

function checkedTaskCount(value: number): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw catalogError('INVALID_METADATA', 'Invalid catalog task count');
  }
  return value;
}
