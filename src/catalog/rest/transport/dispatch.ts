import {
  isTransientHttpStatus, jitteredBackoff, maxTimerDelay,
} from '../../../runtime/retry-timing.js';
import { setTimeout as delay } from 'node:timers/promises';
import {
  catalogTypeError,
  catalogError,
  withIcebergErrorCode,
} from '../../errors.js';
import { preventRedirects } from '../../../io/http/fetch-redirect.js';
import { isRecord } from '../../../metadata/index.js';
import type { GlueRequestSigner } from '../providers/glue.js';
import type {
  HttpMethod, RequestScope, RestResponse,
} from './transport.js';
import type { RestCatalogOptions } from '../types.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
import type { RestOAuth2Session } from '../oauth2-session.js';
import { failRequest, readRestResponse } from './response.js';
import { secureAuthUrl } from './paths.js';
import { millisecondsPerSecond } from '../../../units/time.js';

type Dispatch = { response: Response } | { error: unknown };

const transientSocketErrors = new Set([
  'ECONNRESET',
  'EPIPE',
  'ETIMEDOUT',
  'UND_ERR_SOCKET',
  'UND_ERR_HEADERS_TIMEOUT',
]);

function transientFailure(attempt: Dispatch): boolean {
  if ('response' in attempt) {
    return isTransientHttpStatus(attempt.response.status);
  }
  const error = attempt.error;
  if (!isRecord(error)) {
    return false;
  }
  const code = isRecord(error.cause) ? error.cause.code : error.code;
  return typeof code === 'string' && transientSocketErrors.has(code);
}

function retryDelay(attempt: Dispatch, retries: number): number {
  const header =
    'response' in attempt ? attempt.response.headers.get('retry-after') : null;
  if (header) {
    if (/^\d+$/.test(header)) {
      return Number(header) * millisecondsPerSecond;
    }
    const date = Date.parse(header);
    if (!Number.isNaN(date)) {
      return Math.max(0, date - Date.now());
    }
  }
  return jitteredBackoff(
    retries, millisecondsPerSecond, 64 * millisecondsPerSecond,
  );
}

function discardResponse(attempt: Dispatch): void {
  if ('response' in attempt) {
    void attempt.response.body?.cancel().catch(() => {});
  }
}

function rejectedBearer(response: Response): boolean {
  if (response.status !== 401) {
    return response.status === 419;
  }
  const challenge = response.headers.get('www-authenticate') ?? '';
  return (
    challenge.trim().toLowerCase() === 'bearer' ||
    (/\bBearer\b/i.test(challenge) &&
      /\berror\s*=\s*"?invalid_token"?(?:[\s,]|$)/i.test(challenge))
  );
}

type AccessToken = Awaited<ReturnType<RestOAuth2Session['token']>>;

export interface RequestDispatch {
  url: URL;
  method: HttpMethod;
  headers: Headers;
  session: RestOAuth2Session | undefined;
  ticket: AccessToken | undefined;
  sign: GlueRequestSigner | undefined;
  signal: AbortSignal;
  deadline: number;
  payload: string | undefined;
  keyedMutation: boolean;
}

function dispatchWindow(
  request: RequestDispatch,
  options: RestCatalogOptions,
  keyLifetimeMs: number | undefined,
) {
  const { url, method, signal, sign, payload, deadline, keyedMutation } =
    request;
  const secureAuth = secureAuthUrl(url);
  const readOnly = method === 'GET' || method === 'HEAD';
  let firstSent: number | undefined;
  const canReplay = (wait = 0): boolean => {
    const dispatchTime = performance.now() + wait;
    return (
      dispatchTime < deadline &&
      (readOnly ||
        (keyedMutation &&
          keyLifetimeMs !== undefined &&
          firstSent !== undefined &&
          dispatchTime - firstSent < keyLifetimeMs))
    );
  };
  const send = async (
    requestHeaders: Headers,
    previous?: Dispatch,
  ): Promise<Dispatch> => {
    signal.throwIfAborted();
    const signed = sign
      ? await awaitWithSignal(
          sign(url, method, requestHeaders, payload),
          signal,
        )
      : requestHeaders;
    signal.throwIfAborted();
    if (
      !secureAuth &&
      /(?:^|,\s*)Bearer(?:[ \t]|$)/i.test(signed.get('authorization') ?? '')
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'REST bearer tokens require HTTPS or loopback HTTP',
      );
    }
    if (previous) {
      if (!canReplay()) {
        return previous;
      }
      discardResponse(previous);
    }
    firstSent ??= performance.now();
    try {
      const response = await (options.fetch ?? fetch)(url, {
        method,
        headers: signed,
        redirect: preventRedirects,
        signal,
        ...(payload === undefined ? {} : { body: payload }),
      });
      if (response.redirected || response.type === 'opaqueredirect') {
        discardResponse({ response });
        throw withIcebergErrorCode(
          catalogTypeError('REST catalog redirects are disabled'),
          'INVALID_RESPONSE',
        );
      }
      return { response };
    } catch (error) {
      return { error };
    }
  };
  return { readOnly, canReplay, send };
}

async function retryRequest(
  request: RequestDispatch,
  { readOnly, canReplay, send }: ReturnType<typeof dispatchWindow>,
  initial: Dispatch,
  maxRetries: number,
  scope: RequestScope,
) {
  const { headers, session, signal, keyedMutation } = request;
  let ticket = request.ticket;
  let retryHeaders = headers;
  let attempt = initial;
  let refreshed = false;
  let retries = 0;
  let priorOutcomeUnknown = false;
  try {
    while (true) {
      if (
        'response' in attempt &&
        session?.canRefresh &&
        ticket &&
        retryHeaders.get('authorization') === 'Bearer ' + ticket.value &&
        rejectedBearer(attempt.response)
      ) {
        session.invalidate(ticket);
        if (refreshed || !canReplay()) {
          break;
        }
        ticket = await session.token(signal);
        retryHeaders = new Headers(headers);
        retryHeaders.set('authorization', 'Bearer ' + ticket.value);
        const next = await send(retryHeaders, attempt);
        if (next === attempt) {
          break;
        }
        attempt = next;
        refreshed = true;
        continue;
      }
      if (
        (!readOnly && !keyedMutation) ||
        retries >= maxRetries ||
        !transientFailure(attempt)
      ) {
        break;
      }
      signal.throwIfAborted();
      const wait = retryDelay(attempt, retries);
      if (wait > maxTimerDelay || !canReplay(wait)) {
        break;
      }
      await delay(wait, undefined, { signal });
      if (!canReplay()) {
        break;
      }
      const next = await send(retryHeaders, attempt);
      if (next === attempt) {
        break;
      }
      // A later rejection does not establish the outcome of a failed earlier
      // dispatch.
      priorOutcomeUnknown ||=
        keyedMutation &&
        ('error' in attempt || attempt.response.status !== 429);
      attempt = next;
      retries++;
    }
  } catch (error) {
    discardResponse(attempt);
    failRequest(
      signal.aborted ? signal.reason : error, scope, priorOutcomeUnknown,
    );
  }
  return { attempt, priorOutcomeUnknown };
}

export async function runRestRequest(
  request: RequestDispatch,
  options: RestCatalogOptions,
  keyLifetimeMs: number | undefined,
  maxRetries: number,
  scope: RequestScope,
  progress?: () => void,
): Promise<RestResponse> {
  const dispatch = dispatchWindow(request, options, keyLifetimeMs);
  // Signing and cancellation can fail before the first dispatch.
  const initial = await dispatch.send(request.headers);
  const { attempt, priorOutcomeUnknown } = await retryRequest(
    request, dispatch, initial, maxRetries, scope,
  );
  const fail = (error: unknown): never =>
    failRequest(error, scope, priorOutcomeUnknown);
  if ('error' in attempt) {
    return fail(attempt.error);
  }
  const { response } = attempt;
  return readRestResponse(
    response,
    scope,
    fail,
    { signal: request.signal, progress: response.ok ? progress : undefined },
  );
}
