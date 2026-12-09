import { createHash } from 'node:crypto';
import { catalogError } from '../../../errors.js';
import type { RestActionState, RestTableAccessContext } from '../../types.js';
import { errorResponse } from './protocol.js';

const uuidV7Pattern =
  /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu;

export interface PreparedIdempotencyRequest {
  request: Request;
  idempotency?: RestActionState['idempotency'];
}

export function prepareIdempotency(
  context: RestTableAccessContext,
  request: Request,
  principalId: string,
): PreparedIdempotencyRequest | Promise<PreparedIdempotencyRequest> {
  const idempotency = context.idempotency;
  if (
    !idempotency ||
    !['POST', 'DELETE'].includes(request.method.toUpperCase())
  ) {
    return { request };
  }
  const value = request.headers.get('idempotency-key');
  if (value === null) {
    return { request };
  }
  if (!uuidV7Pattern.test(value)) {
    return Promise.reject(catalogError(
      'INVALID_ARGUMENT', 'Idempotency-Key must be a UUIDv7 value',
    ));
  }
  return fingerprintRequest(
    request,
    context.maxRequestBytes,
    idempotency.scope,
    principalId,
  ).then((prepared) => ({
    request: prepared.request,
    idempotency: {
      key: value.toLowerCase(),
      fingerprint: prepared.fingerprint,
      scope: idempotency.scope + ':' + createHash('sha256')
        .update(principalId).digest('hex'),
    },
  }));
}

export async function runIdempotentMutation(
  context: RestTableAccessContext,
  actionState: RestActionState,
  execute: () => Promise<Response>,
): Promise<Response> {
  const idempotency = context.idempotency;
  const keyedRequest = actionState.idempotency;
  if (!idempotency || !keyedRequest) {
    return execute();
  }
  return idempotency.store.run({
    ...keyedRequest,
    scope: keyedRequest.scope ?? idempotency.scope,
    lifetimeMs: idempotency.lifetimeMs,
  }, async () => {
    try {
      return await execute();
    } catch (error) {
      return errorResponse(error, actionState.value);
    }
  });
}

async function fingerprintRequest(
  request: Request,
  maxBytes: number,
  scope: string,
  principalId: string,
): Promise<{ fingerprint: string; request: Request }> {
  const url = new URL(request.url);
  const compare = (left: string, right: string): number => {
    if (left < right) {
      return -1;
    }
    if (left > right) {
      return 1;
    }
    return 0;
  };
  const query = Array.from(url.searchParams.entries()).sort(
    ([leftKey, leftValue], [rightKey, rightValue]) =>
      compare(leftKey, rightKey) || compare(leftValue, rightValue),
  );
  const ignoredHeaders = new Set([
    'authorization',
    'baggage',
    'cookie',
    'cookie2',
    'date',
    'forwarded',
    'idempotency-key',
    'proxy-authorization',
    'traceparent',
    'tracestate',
    'uber-trace-id',
    'via',
    'x-amzn-trace-id',
    'x-amz-cf-id',
    'x-cloud-trace-context',
    'x-correlation-id',
    'x-real-ip',
    'x-request-id',
    'x-amz-content-sha256',
    'x-amz-date',
    'x-amz-security-token',
    'x-amzn-date',
  ]);
  const ignoredHeaderPrefixes = [
    'cf-',
    'x-b3-',
    'x-envoy-',
    'x-forwarded-',
  ];
  const headers: Array<[string, string]> = [];
  request.headers.forEach((value, name) => {
    if (
      !ignoredHeaders.has(name) &&
      !ignoredHeaderPrefixes.some((prefix) => name.startsWith(prefix))
    ) {
      headers.push([name, value]);
    }
  });
  headers.sort(([leftName, leftValue], [rightName, rightValue]) =>
    compare(leftName, rightName) || compare(leftValue, rightValue),
  );
  const hash = createHash('sha256');
  hash.update(JSON.stringify([
    scope,
    principalId,
    request.method.toUpperCase(),
    url.pathname,
    query,
    headers,
  ]));
  const body = request.body;
  const hasBody = body !== null;
  const reader = body?.getReader();
  let bytes = 0;
  const chunks: Uint8Array[] = [];
  try {
    if (reader) {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) {
          break;
        }
        bytes += value.byteLength;
        if (bytes > maxBytes) {
          void reader.cancel().catch(() => {});
          throw catalogError(
            'DATA_SIZE_LIMIT',
            'REST request body exceeds the configured limit',
          );
        }
        chunks.push(value);
        hash.update(value);
      }
    }
  } finally {
    reader?.releaseLock();
  }
  const bodyBytes = new Uint8Array(bytes);
  let offset = 0;
  for (const chunk of chunks) {
    bodyBytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return {
    fingerprint: hash.digest('hex'),
    request: new Request(request.url, {
      method: request.method,
      headers: request.headers,
      ...(hasBody && { body: bodyBytes }),
      signal: request.signal,
    }),
  };
}
