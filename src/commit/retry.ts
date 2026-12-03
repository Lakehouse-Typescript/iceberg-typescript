import { jitteredCommitBackoff } from '../runtime/retry-timing.js';
import { IcebergError } from '../errors.js';
import { setTimeout as delay } from 'node:timers/promises';
import { CommitConflictError } from './errors.js';
import { propertyInt } from '../metadata/index.js';
import type { TableMetadata } from '../metadata/index.js';
import type { AppendOptions } from '../write/index.js';
import type { WriteControl } from '../write/control.js';

export type WaitForCommitRetry = (
  attempt: number,
  started: number,
) => Promise<boolean>;

export function commitRetryPolicy(
  metadata: TableMetadata,
  options: Pick<AppendOptions, 'retries' | 'signal'>,
) {
  const retries =
    options.retries ?? propertyInt(metadata, 'commit.retry.num-retries', 10);
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid commit retry count');
  }
  const minWait = propertyInt(metadata, 'commit.retry.min-wait-ms', 100);
  const maxWait = propertyInt(metadata, 'commit.retry.max-wait-ms', 1_000);
  const timeout = propertyInt(
    metadata,
    'commit.retry.total-timeout-ms',
    1_800_000,
  );

  return async function waitForRetry(
    attempt: number,
    started: number,
  ): Promise<boolean> {
    options.signal?.throwIfAborted();
    // Java allows one retry before applying the duration limit.
    if (
      attempt >= retries ||
      (attempt > 0 && performance.now() - started > timeout)
    ) {
      return false;
    }
    const wait = jitteredCommitBackoff(attempt, minWait, maxWait);
    if (wait > 0) {
      try {
        await delay(wait, undefined, {
          signal: options.signal,
        });
      } catch (error) {
        options.signal?.throwIfAborted();
        throw error;
      }
    }
    return true;
  };
}

export const noCommitRetry: WaitForCommitRetry = async () => false;

/**
 * Honors configured retry settings while keeping unconfigured metadata changes
 * pinned to their base.
 */
export function metadataCommitRetryPolicy(
  metadata: TableMetadata,
  signal?: AbortSignal,
): WaitForCommitRetry {
  const keys = [
    'num-retries',
    'min-wait-ms',
    'max-wait-ms',
    'total-timeout-ms',
  ];
  return keys.some(
    (key) => metadata.properties?.[`commit.retry.${key}`] !== undefined,
  )
    ? commitRetryPolicy(metadata, { signal })
    : noCommitRetry;
}

/**
 * Each retry prepares against refreshed metadata. Eligibility is decided only
 * for publication errors.
 */
export async function retryCommit<Table, Prepared>(
  table: Table,
  waitForRetry: WaitForCommitRetry,
  prepare: (table: Table, attempt: number) => Promise<Prepared>,
  commit: (table: Table, prepared: Prepared) => Promise<Table>,
  policy: {
    canRetry: (error: unknown, table: Table, prepared: Prepared) => boolean;
    refresh: (
      error: unknown,
      table: Table,
      prepared: Prepared,
    ) => Promise<Table | undefined>;
  },
): Promise<Table> {
  const started = performance.now();
  for (let attempt = 0; ; attempt++) {
    const prepared = await prepare(table, attempt);
    try {
      return await commit(table, prepared);
    } catch (error) {
      if (
        !policy.canRetry(error, table, prepared) ||
        !(await waitForRetry(attempt, started))
      ) {
        throw error;
      }
      const next = await policy.refresh(error, table, prepared);
      if (next === undefined) {
        throw error;
      }
      table = next;
    }
  }
}

export function retryCommitConflicts<
  Table extends { refresh(): Promise<Table> },
  Prepared,
>(
  table: Table,
  waitForRetry: WaitForCommitRetry,
  prepare: (table: Table, attempt: number) => Promise<Prepared>,
  commit: (table: Table, prepared: Prepared) => Promise<Table>,
  control?: WriteControl,
): Promise<Table> {
  return retryCommit(table, waitForRetry, prepare, commit, {
    canRetry: (error) =>
      error instanceof CommitConflictError &&
      error.icebergCode === 'COMMIT_CONFLICT' &&
      !control?.failedBeforeCommit(error),
    refresh: (_, current) => current.refresh(),
  });
}
