import type { IncomingMessage } from 'node:http';
import { IcebergError } from '../../errors.js';
import { combineReadSignals, storageHttpErrorCode } from '../files/file-io.js';
import { sendHttpRequest } from '../http/cloud-request.js';

/** HTTP error returned by Google Cloud Storage. */
export class GcsFileIOError extends IcebergError {
  constructor(
    readonly status: number,
    method: string,
  ) {
    super(
      storageHttpErrorCode(status),
      `GCS ${method} returned HTTP ${status}`,
    );
    this.name = 'GcsFileIOError';
  }
}

export interface GcsRequestOptions {
  headers?: Record<string, string>;
  signal?: AbortSignal | undefined;
  bytes?: Uint8Array;
  anonymous?: boolean;
  cleanup?: boolean;
  download?: boolean;
  accept?: readonly number[];
}

export type GcsRequest = (
  method: 'GET' | 'POST' | 'PUT' | 'DELETE',
  url: URL,
  options?: GcsRequestOptions,
) => Promise<IncomingMessage>;

export function gcsRequest(
  tokenSource: string | (() => string | Promise<string>) | undefined,
  scope: AbortSignal | undefined,
  timeoutMs: number,
): GcsRequest {
  return async (
    method,
    url,
    { headers, signal, bytes, anonymous, cleanup, download, accept } = {},
  ) => {
    const active = combineReadSignals(cleanup ? undefined : scope, signal);
    active?.throwIfAborted();
    let authorization: string | undefined;
    if (!anonymous && tokenSource !== undefined) {
      const token =
        typeof tokenSource === 'function' ? await tokenSource() : tokenSource;
      if (typeof token !== 'string' || !/^[\x21-\x7e]+$/.test(token)) {
        throw new IcebergError(
          'AUTHENTICATION_FAILED',
          'Invalid GCS access token',
        );
      }
      authorization = 'Bearer ' + token;
    }
    const requestSignal = combineReadSignals(
      active, download ? undefined : AbortSignal.timeout(timeoutMs),
    );
    requestSignal?.throwIfAborted();
    // Node transport preserves compressed bytes and does not follow redirects.
    const response = await sendHttpRequest(url, {
      method,
      signal: requestSignal,
      headers: { ...headers, ...(authorization && { authorization }) },
      bytes,
      disableDenoAgent: method !== 'GET',
      ...(download && { downloadTimeoutMs: timeoutMs }),
    }).catch((error: unknown) => {
      active?.throwIfAborted();
      throw error;
    });
    const status = response.statusCode ?? 0;
    if (
      (status >= 200 && status < 300) ||
      (method === 'DELETE' && status === 404) ||
      accept?.includes(status)
    ) {
      return response;
    }
    response.destroy();
    throw new GcsFileIOError(status, method);
  };
}

export async function discardGcsResponse(
  response: IncomingMessage,
): Promise<void> {
  const body: AsyncIterable<unknown, unknown, unknown> = response;
  for await (const _chunk of body) {
    // Drain small acknowledgments so the connection can be reused.
  }
}
