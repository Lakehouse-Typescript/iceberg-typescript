import type { ClientRequest } from 'node:http';
import { IcebergError } from '../../errors.js';
import { maxTimerDelay } from '../../runtime/retry-timing.js';

export function setDownloadTimeout(
  request: ClientRequest,
  timeoutMs: number,
): void {
  const headers = AbortSignal.timeout(timeoutMs);
  const noHeaders = () => {
    request.destroy(new IcebergError('TIMEOUT', 'Download headers timed out'));
  };
  const receivedHeaders = () => headers.removeEventListener('abort', noHeaders);
  headers.addEventListener('abort', noHeaders, { once: true });
  request.once('close', receivedHeaders);
  request.once('response', (response) => {
    receivedHeaders();
    response.setTimeout(Math.min(timeoutMs, maxTimerDelay), () => {
      if (!response.complete) {
        response.destroy(new IcebergError('TIMEOUT', 'Download stalled'));
      }
    });
  });
}
