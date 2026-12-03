import { setTimeout as delay } from 'node:timers/promises';
import { isRecord } from '../../metadata/schema/values.js';
import { millisecondsPerSecond } from '../../units/time.js';

const initialUploadRetryDelayMs = 50;
const maximumUploadRetryDelayMs = millisecondsPerSecond;

export function isRetryableUploadError(
  error: unknown,
  status?: number,
): boolean {
  if (status !== undefined) {
    return status === 408 || status === 429 || status >= 500;
  }
  return (
    isRecord(error) &&
    typeof error.code === 'string' &&
    [
      'ABORT_ERR',
      'ECONNREFUSED',
      'ECONNRESET',
      'EAI_AGAIN',
      'EPIPE',
      'ERR_STREAM_PREMATURE_CLOSE',
      'ETIMEDOUT',
    ].includes(error.code)
  );
}

export async function waitForUploadRetry(
  attempt: number,
  signal?: AbortSignal,
): Promise<void> {
  await delay(
    Math.min(
      maximumUploadRetryDelayMs,
      initialUploadRetryDelayMs * 2 ** attempt,
    ),
    undefined,
    { signal },
  ).catch(
    (error: unknown) => {
      signal?.throwIfAborted();
      throw error;
    },
  );
}
