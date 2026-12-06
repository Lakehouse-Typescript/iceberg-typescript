import type { IncomingMessage } from 'node:http';
import { createRequire } from 'node:module';
import { IcebergError } from '../../errors.js';
import { isRecord } from '../../metadata/schema/values.js';
import { setDownloadTimeout } from './download-timeout.js';

interface CloudRequestOptions {
  method: string;
  path?: string | undefined;
  headers?: Record<string, string> | undefined;
  signal?: AbortSignal | undefined;
  bytes?: Uint8Array | undefined;
  downloadTimeoutMs?: number | undefined;
  disableDenoAgent?: boolean | undefined;
}

type HttpRequest = typeof import('node:http')['request'];

// Load only the native request function to keep the Fetch runtime lazy.
const requireTransport = createRequire(import.meta.url);
let httpRequest: HttpRequest | undefined;
let httpsRequest: HttpRequest | undefined;

function hasRequest(module: unknown): module is { request: HttpRequest } {
  return isRecord(module) && typeof module.request === 'function';
}

function loadRequest(protocol: 'node:http' | 'node:https'): HttpRequest {
  const module: unknown = requireTransport(protocol);
  if (!hasRequest(module)) {
    throw new IcebergError('INTERNAL_ERROR', `Missing ${protocol} transport`);
  }
  return module.request;
}

export function sendHttpRequest(
  url: URL,
  {
    method,
    path,
    headers,
    signal,
    bytes,
    downloadTimeoutMs,
    disableDenoAgent,
  }:
    CloudRequestOptions,
  joinDuplicateHeaders = false,
): Promise<IncomingMessage> {
  const useDenoAgent = disableDenoAgent ??
    (method !== 'GET' && method !== 'HEAD');
  const transport = url.protocol === 'https:'
    ? (httpsRequest ??= loadRequest('node:https'))
    : (httpRequest ??= loadRequest('node:http'));
  return new Promise<IncomingMessage>((resolve, reject) => {
    const request = transport(url, {
      method,
      ...(path !== undefined && { path }),
      headers,
      signal,
      joinDuplicateHeaders,
      // Let the upload code handle an ambiguous response from a mutation.
      ...(process.versions.deno && useDenoAgent && {
        agent: false,
      }),
    }, resolve);
    request.once('error', reject);
    if (downloadTimeoutMs !== undefined) {
      setDownloadTimeout(request, downloadTimeoutMs);
    }
    request.end(bytes);
  });
}
