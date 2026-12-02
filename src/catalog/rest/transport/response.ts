import { isRecord, parseIcebergJson } from '../../../metadata/index.js';
import {
  restInvalidJsonError,
  restCommitUnknownError,
  restCatalogError,
  RestCatalogError,
  RestCommitUnknownError,
} from '../errors.js';
import type { RequestScope, RestResponse } from './transport.js';
import { RestOAuth2Error } from '../oauth2-session.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
import { catalogError } from '../../errors.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

const maxRestResponseBytes = 64 * bytesPerMebibyte;

interface BodyTimeout {
  signal: AbortSignal;
  progress?: (() => void) | undefined;
}

async function readBody(response: Response, timeout?: BodyTimeout) {
  if (!response.body) {
    return '';
  }
  timeout?.signal.throwIfAborted();
  timeout?.progress?.();
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let text = '';
  let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await awaitWithSignal(
        reader.read(), timeout?.signal,
      );
      if (done) {
        return text + decoder.decode();
      }
      if (value.byteLength) {
        bytes += value.byteLength;
        if (bytes > maxRestResponseBytes) {
          throw catalogError(
            'INVALID_RESPONSE', 'REST catalog response exceeds 64 MiB',
          );
        }
        timeout?.progress?.();
        text += decoder.decode(value, { stream: true });
      }
    }
  } catch (error) {
    void reader.cancel(error).catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

export function failRequest(
  error: unknown,
  scope: RequestScope,
  priorOutcomeUnknown: boolean,
): never {
  if (scope.commit) {
    const classified =
      error instanceof RestOAuth2Error ||
      error instanceof RestCommitUnknownError ||
      (error instanceof RestCatalogError &&
        error.status !== 408 &&
        (error.status < 500 || error.status >= 600) &&
        error.type !== 'CommitStateUnknownException');
    if (priorOutcomeUnknown || !classified) {
      throw restCommitUnknownError(
        'REST catalog did not confirm the outcome of the commit',
        error,
      );
    }
  }
  throw error;
}

export async function readRestResponse(
  response: Response,
  scope: RequestScope,
  fail: (error: unknown) => never,
  timeout?: BodyTimeout,
): Promise<RestResponse> {
  if (response.status === 304 && scope.ifNoneMatch !== undefined) {
    return { body: undefined, notModified: true };
  }
  let raw: string;
  try {
    raw = await readBody(response, timeout);
  } catch (error) {
    if (response.ok) {
      return fail(error);
    }
    // The status is already definitive even when the error body is truncated
    // or the caller cancels while it is being read.
    return fail(restCatalogError(
      response.status,
      response.statusText,
      `REST catalog returned HTTP ${response.status}`,
      scope.errorOperation,
    ));
  }
  let decoded: unknown;
  if (raw) {
    try {
      decoded = parseIcebergJson(raw);
    } catch (error) {
      if (response.ok) {
        return fail(restInvalidJsonError(error));
      }
    }
  }
  if (!response.ok) {
    const nested = isRecord(decoded) ? decoded.error : undefined;
    const error = isRecord(nested) ? nested : undefined;
    return fail(
      restCatalogError(
        response.status,
        typeof error?.type === 'string' ? error.type : response.statusText,
        typeof error?.message === 'string'
          ? error.message
          : `REST catalog returned HTTP ${response.status}`,
        scope.errorOperation,
      ),
    );
  }
  const etag = response.headers.get('etag');
  const cacheControl = response.headers.get('cache-control');
  return {
    body: decoded,
    ...(etag !== null && { etag }),
    ...(cacheControl !== null && { cacheControl }),
  };
}
