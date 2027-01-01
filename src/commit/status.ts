import { jitteredBackoff, maxTimerDelay } from '../runtime/retry-timing.js';
import { IcebergError } from '../errors.js';
import { setTimeout as delay } from 'node:timers/promises';
import { propertyInt } from '../metadata/index.js';
import { awaitWithSignal } from '../runtime/abort.js';
import {
  millisecondsPerMinute, millisecondsPerSecond,
} from '../units/time.js';

export function commitStatusPolicy(metadata: {
  properties?: Readonly<Record<string, string>> | undefined;
}, verificationSignal?: () => AbortSignal) {
  return {
    ...(verificationSignal && { verificationSignal }),
    retries: propertyInt(metadata, 'commit.status-check.num-retries', 3),
    minWaitMs: propertyInt(
      metadata, 'commit.status-check.min-wait-ms', millisecondsPerSecond,
    ),
    maxWaitMs: propertyInt(
      metadata, 'commit.status-check.max-wait-ms', millisecondsPerMinute,
    ),
    timeoutMs: propertyInt(
      metadata,
      'commit.status-check.total-timeout-ms',
      30 * millisecondsPerMinute,
    ),
  };
}

export type CommitStatusPolicy = ReturnType<typeof commitStatusPolicy>;

/**
 * Positive evidence can confirm a commit. An absent receipt always leaves the
 * outcome open.
 */
export async function checkCommitStatus<T>(
  policy: CommitStatusPolicy,
  observe: (signal: AbortSignal) => Promise<T | undefined>,
  cancellation?: AbortSignal,
): Promise<{ value: T } | { cause: unknown }> {
  const timeout = Math.min(maxTimerDelay, Math.max(1, policy.timeoutMs));
  const deadline = performance.now() + timeout;
  const controller = new AbortController();
  let signal = controller.signal;
  try {
    const shared = policy.verificationSignal?.();
    if (shared || cancellation) {
      signal = AbortSignal.any([
        signal, ...(cancellation ? [cancellation] : []), ...(shared ? [shared] : []),
      ]);
    }
  } catch (cause) {
    // Publication already ran. A failed verification hook leaves its outcome open.
    return { cause };
  }
  const timeoutError = new IcebergError(
    'TIMEOUT',
    'Commit status check timed out',
  );
  const timer = setTimeout(() => controller.abort(timeoutError), timeout);
  let cause: unknown;
  try {
    for (let attempt = 0; ; attempt++) {
      try {
        signal.throwIfAborted();
        const value = await awaitWithSignal(observe(signal), signal);
        if (
          value !== undefined &&
          !signal.aborted &&
          performance.now() < deadline
        ) {
          return { value };
        }
      } catch (error) {
        cause = error;
      }
      if (signal.aborted || performance.now() >= deadline) {
        const reason: unknown = signal.reason;
        return { cause: signal.aborted ? reason : timeoutError };
      }
      if (attempt >= policy.retries) {
        return { cause };
      }
      const wait = Math.min(
        jitteredBackoff(attempt, policy.minWaitMs, policy.maxWaitMs),
        policy.maxWaitMs,
      );
      if (wait > 0) {
        try {
          await delay(wait, undefined, { signal });
        } catch (error) {
          return { cause: error };
        }
      }
      if (performance.now() >= deadline) {
        return { cause: timeoutError };
      }
    }
  } finally {
    clearTimeout(timer);
  }
}
