import type { IncomingMessage } from 'node:http';
import { createRequire } from 'node:module';
import { buffer } from 'node:stream/consumers';
import { IcebergError } from '../../errors.js';
import { isRecord } from '../../metadata/values.js';
import { setDownloadTimeout } from './download-timeout.js';
import type { CloudRequestOptions, CloudResponse } from './cloud-response.js';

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
  { method, path, headers, signal, bytes, downloadTimeoutMs }:
    CloudRequestOptions,
  joinDuplicateHeaders = false,
): Promise<IncomingMessage> {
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
      ...(process.versions.deno && method !== 'GET' && method !== 'HEAD' && {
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

export async function cloudRequest(
  url: URL, options: CloudRequestOptions,
): Promise<CloudResponse> {
  const response = await sendHttpRequest(url, options);
  const fields = Object.fromEntries(
    Object.entries(response.headers).flatMap(([name, value]) =>
      typeof value === 'string' ? [[name, value]] : [],
    ),
  );
  return {
    statusCode: response.statusCode ?? 0,
    headers: fields,
    bytes: () => buffer(response),
    async discard() {
      const body: AsyncIterable<unknown, unknown, unknown> = response;
      for await (const _chunk of body) {
        // Drain acknowledgments so the connection can be reused.
      }
    },
    cancel() {
      response.destroy();
    },
  };
}
