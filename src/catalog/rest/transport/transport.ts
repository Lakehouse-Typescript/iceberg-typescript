import packageInfo from '#package-metadata' with { type: 'json' };
import { stringifyIcebergJson } from '../../../metadata/index.js';
import {
  catalogError,
  getIcebergErrorCode,
  restOAuth2Error,
} from '../../errors.js';
import type { RestErrorOperation } from '../errors.js';
import type { GlueRequestSigner } from '../providers/glue.js';
import {
  RestOAuth2Session,
  scopedOAuth2Subject,
} from '../oauth2-session.js';
import {
  runRestRequest, type RequestDispatch,
} from './dispatch.js';
import { uuidV7 } from './idempotency.js';
import { restReadTimeout, restRequestTimeout } from './read-timeout.js';
import { requestUrl } from './paths.js';
import type { RestCatalogOptions, RestSignerOptions } from '../types.js';
import { awaitWithSignal } from '../../../runtime/abort.js';

export { idempotencyLifetimeMs } from './idempotency.js';
export { encodeComponent } from '../../../io/locations/uri-component.js';
export {
  advertisesTableEndpoint, restEndpoint, restPathSegment,
  restPrefixSegment, restStringMap,
} from './paths.js';

export type Query = Record<string, string | undefined>;
export type RestResponse =
  | { body: unknown; etag?: string; cacheControl?: string; notModified?: never }
  | { body: undefined; etag?: never; cacheControl?: never; notModified: true };
export type HttpMethod = 'GET' | 'POST' | 'DELETE' | 'HEAD';

export interface RequestScope {
  commit?: boolean;
  errorOperation?: RestErrorOperation;
  token?: string | undefined;
  authConfig?: Readonly<Record<string, string>> | undefined;
  signal?: AbortSignal | undefined;
  referencedBy?: string | undefined;
  ifNoneMatch?: string;
  signerAuth?: RestSignerOptions;
  signingHeaders?: Record<string, string[]> | undefined;
  delegateStorage?: boolean;
}

const accessDelegationHeader = 'x-iceberg-access-delegation';
const clientProduct = `${packageInfo.name}/${packageInfo.version}`;

function requestAbortReason(
  signal: AbortSignal,
  timeout: { signal: AbortSignal },
  callerSignal?: AbortSignal,
): unknown {
  const reason: unknown = signal.reason;
  if (callerSignal?.aborted && Object.is(reason, callerSignal.reason)) {
    return reason;
  }
  if (timeout.signal.aborted && Object.is(reason, timeout.signal.reason)) {
    if (getIcebergErrorCode(reason) === 'TIMEOUT') {
      return reason;
    }
    return catalogError('TIMEOUT', 'REST request timed out', {
      cause: reason,
    });
  }
  return reason;
}

function clientUserAgent(configured: string): string {
  const commentStart = configured.indexOf('(');
  const beforeComment = commentStart < 0
    ? configured
    : configured.slice(0, commentStart).trimEnd();
  const products = beforeComment.split(/\s+/).filter(
    (product) => product && !product.startsWith(`${packageInfo.name}/`),
  );
  products.push(clientProduct);
  if (commentStart >= 0) {
    products.push(configured.slice(commentStart));
  }
  return products.join(' ');
}

async function configuredRequestToken(
  tokenSource: RestSignerOptions['token'],
  scopedToken: string | undefined,
  session: RestOAuth2Session | undefined,
  sign: GlueRequestSigner | undefined,
  signal: AbortSignal,
  timeout: { signal: AbortSignal },
  callerSignal?: AbortSignal,
): Promise<string | undefined> {
  if (sign) {
    return;
  }
  if (scopedToken != null) {
    return scopedToken;
  }
  if (session) {
    return;
  }
  if (typeof tokenSource !== 'function') {
    return tokenSource;
  }
  try {
    return await awaitWithSignal(tokenSource(), signal);
  } catch (error) {
    if (signal.aborted) {
      throw requestAbortReason(signal, timeout, callerSignal);
    }
    throw error;
  }
}

function explicitAccessDelegation(
  options: RestCatalogOptions,
): string | false | undefined {
  const choice = options.accessDelegation;
  if (choice === undefined) {
    return;
  }
  if (new Headers(options.headers).has(accessDelegationHeader)) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Set accessDelegation or X-Iceberg-Access-Delegation',
    );
  }
  if (choice === false || choice === 'none') {
    return choice;
  }
  const modes: readonly unknown[] = Array.isArray(choice)
    ? Array.from<unknown>(choice)
    : [choice];
  if (
    modes.length === 0 ||
    modes.some(
      (mode) => mode !== 'vended-credentials' && mode !== 'remote-signing',
    )
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid accessDelegation');
  }
  return [...new Set(modes)].join(',');
}

export class RestTransport {
  private readonly accessDelegation: string | false | undefined;
  private readonly maxRetries: number;
  private readonly preferIdentityEncoding: boolean;
  private readonly scopedSessions = new WeakMap<
    Readonly<Record<string, string>>,
    {
      token: string;
      type: string;
      session: RestOAuth2Session;
    }
  >();

  constructor(
    private readonly base: URL,
    private readonly options: RestCatalogOptions,
    private readonly keyLifetimeMs: number | undefined,
    private readonly oauth2?: RestOAuth2Session,
    private readonly signGlueRequest?: GlueRequestSigner,
  ) {
    this.accessDelegation = explicitAccessDelegation(options);
    const host = base.hostname;
    this.preferIdentityEncoding =
      !options.fetch &&
      !signGlueRequest &&
      (host === '[::1]' ||
        host === 'localhost' ||
        host === 'localhost.' ||
        /^127(?:\.\d{1,3}){3}$/.test(host));
    const retries = options.properties?.['rest.client.max-retries'];
    const count = Number(retries);
    this.maxRetries =
      retries !== undefined &&
      /^\d+$/.test(retries) &&
      Number.isSafeInteger(count)
        ? count
        : 5;
  }

  private session(
    config: RequestScope['authConfig'],
  ): RestOAuth2Session | undefined {
    if (!config) {
      return this.oauth2;
    }
    const subject = scopedOAuth2Subject(config);
    if (!subject) {
      return this.oauth2;
    }
    const cached = this.scopedSessions.get(config);
    if (cached?.token === subject.token && cached.type === subject.type) {
      return cached.session;
    }
    const session =
      this.oauth2?.scoped(subject.token, subject.type) ??
      this.scopedBearerSession(subject);
    this.scopedSessions.set(config, { ...subject, session });
    return session;
  }

  private scopedBearerSession({
    token,
    type,
  }: {
    token: string;
    type: string;
  }): RestOAuth2Session {
    const {
      'oauth2-server-uri': tokenUrl,
      scope,
      audience,
      resource,
    } = this.options.properties ?? {};
    if (!tokenUrl?.trim()) {
      throw restOAuth2Error(0, 'missing_scoped_token_endpoint');
    }
    const headerToken = /^Bearer (.+)$/i.exec(
      new Headers(this.options.headers).get('authorization') ?? '',
    )?.[1];
    const actorToken = this.options.token ?? headerToken;
    try {
      return RestOAuth2Session.scoped(
        this.base,
        {
          tokenUrl,
          grantType: 'token_exchange',
          subjectToken: token,
          subjectTokenType: type,
          ...(actorToken !== undefined && { actorToken }),
          ...(scope !== undefined && { scope }),
          ...(audience !== undefined && { audience }),
          ...(resource !== undefined && { resource }),
        },
        this.options.fetch,
        this.options.timeoutMs,
      );
    } catch {
      throw restOAuth2Error(0, 'invalid_scoped_token_endpoint');
    }
  }

  private requestHeaders(
    auth: RestCatalogOptions | RestSignerOptions,
    sameOrigin: boolean,
    sign: GlueRequestSigner | undefined,
    scope: RequestScope,
  ): Headers {
    const headers = new Headers(auth.headers);
    headers.set('accept', 'application/json');
    headers.set('x-client-version', packageInfo.version);
    if (sameOrigin && !scope.signerAuth) {
      const configured = headers.get('user-agent');
      // Browsers manage this header and may require a CORS preflight for it.
      if (configured !== null || typeof globalThis.location === 'undefined') {
        headers.set('user-agent', clientUserAgent(configured ?? ''));
      }
    }
    if (
      this.preferIdentityEncoding &&
      sameOrigin &&
      !scope.signerAuth &&
      !headers.has('accept-encoding')
    ) {
      // Avoid compression overhead for the local catalog.
      headers.set('accept-encoding', 'identity');
    }
    if (sameOrigin && scope.delegateStorage && this.accessDelegation) {
      headers.set(accessDelegationHeader, this.accessDelegation);
    } else if (
      scope.delegateStorage &&
      this.accessDelegation === undefined &&
      (this.options.s3 || this.options.gcs || this.options.azure) &&
      !this.options.fileIO &&
      !headers.has(accessDelegationHeader)
    ) {
      const remoteSigning =
        this.options.s3 && this.options.s3.remoteSigning !== false && !sign;
      headers.set(
        accessDelegationHeader,
        remoteSigning
          ? 'vended-credentials,remote-signing'
          : 'vended-credentials',
      );
    }
    if (scope.ifNoneMatch !== undefined) {
      headers.set('if-none-match', scope.ifNoneMatch);
    }
    return headers;
  }

  private async prepareRequest(
    method: HttpMethod,
    url: URL,
    body: unknown,
    scope: RequestScope,
    timeout: { signal: AbortSignal; deadline: number },
  ): Promise<RequestDispatch> {
    const auth = scope.signerAuth ?? this.options;
    const sameOrigin = url.origin === this.base.origin;
    const sign =
      sameOrigin && !scope.signerAuth ? this.signGlueRequest : undefined;
    const headers = this.requestHeaders(auth, sameOrigin, sign, scope);
    const scopedToken =
      scope.token ??
      (sameOrigin && !scope.signerAuth ? scope.authConfig?.token : undefined);
    const session =
      scopedToken === undefined && !scope.signerAuth && sameOrigin && !sign
        ? this.session(scope.authConfig)
        : undefined;
    const signal = scope.signal
      ? AbortSignal.any([timeout.signal, scope.signal])
      : timeout.signal;
    const throwIfAborted = () => {
      if (signal.aborted) {
        throw requestAbortReason(signal, timeout, scope.signal);
      }
    };
    throwIfAborted();
    const configured = await configuredRequestToken(
      auth.token,
      scopedToken,
      session,
      sign,
      signal,
      timeout,
      scope.signal,
    );
    throwIfAborted();
    const ticket = session && (await session.token(signal));
    const token = ticket?.value ?? configured;
    if (token) {
      headers.set('authorization', 'Bearer ' + token);
    }
    const { payload, keyedMutation } = this.requestPayload(
      headers, method, sameOrigin, body, scope,
    );
    return {
      url, method, headers, session, ticket, sign, signal, payload,
      deadline: timeout.deadline,
      keyedMutation,
    };
  }

  private requestPayload(
    headers: Headers,
    method: HttpMethod,
    sameOrigin: boolean,
    body: unknown,
    scope: RequestScope,
  ) {
    if (body !== undefined) {
      headers.set('content-type', 'application/json');
    }
    const canKeyMutation =
      this.keyLifetimeMs !== undefined &&
      sameOrigin &&
      (method === 'POST' || method === 'DELETE');
    for (const [name, values] of Object.entries(scope.signingHeaders ?? {})) {
      headers.set(name, values.join(', '));
    }
    headers.delete('idempotency-key');
    if (canKeyMutation) {
      headers.set('idempotency-key', uuidV7());
    }
    const payload = body === undefined ? undefined : stringifyIcebergJson(body);
    return { payload, keyedMutation: canKeyMutation };
  }

  async request(
    method: HttpMethod,
    path: string | URL,
    query: Query = {},
    body?: unknown,
    scope: RequestScope = {},
  ): Promise<RestResponse> {
    const url = requestUrl(this.base, path, query, scope.referencedBy);
    const timeoutMs = this.options.timeoutMs ?? 30_000;
    const readTimeout = (method === 'GET' || method === 'HEAD') &&
      !scope.commit
      ? restReadTimeout(timeoutMs)
      : undefined;
    const timeout = readTimeout ?? restRequestTimeout(timeoutMs);
    try {
      const request = await this.prepareRequest(
        method, url, body, scope, timeout,
      );
      return await runRestRequest(
        request, this.options, this.keyLifetimeMs, this.maxRetries, scope,
        readTimeout?.progress,
      );
    } finally {
      timeout.clear();
    }
  }
}
