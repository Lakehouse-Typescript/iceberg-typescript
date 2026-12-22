import { awaitWithSignal } from '../../runtime/abort.js';
import { preventRedirects } from '../../io/http/fetch-redirect.js';
import {
  catalogError,
  restOAuth2Error,
  RestOAuth2Error,
} from '../errors.js';
import { isArray, isRecord } from '../../metadata/index.js';

import { tokenEndpoint } from './oauth2-settings.js';
import { restRequestTimeout } from './transport/read-timeout.js';
import type { RestOAuth2Options, TokenSource } from './oauth2-settings.js';
import {
  millisecondsPerHour, millisecondsPerSecond,
} from '../../units/time.js';

export { oauth2Properties, scopedOAuth2Subject } from './oauth2-settings.js';
export type { RestOAuth2Options } from './oauth2-settings.js';
export { RestOAuth2Error };

const CLIENT_CREDENTIALS = 'client_credentials';
const TOKEN_EXCHANGE = 'urn:ietf:params:oauth:grant-type:token-exchange';
const ACCESS_TOKEN_TYPE = 'urn:ietf:params:oauth:token-type:access_token';
const DEFAULT_LIFETIME = millisecondsPerHour;
const commonErrors = new Set([
  'invalid_request',
  'invalid_client',
  'invalid_grant',
  'unauthorized_client',
  'unsupported_grant_type',
  'invalid_scope',
  'invalid_target',
  'server_error',
  'temporarily_unavailable',
]);

interface AccessToken {
  value: string;
  refreshAt: number;
  refreshToken?: string;
}

type SessionSettings = RestOAuth2Options & { tokenHeaders: Headers };

function positiveLifetime(
  value: number,
  maximum = Number.MAX_SAFE_INTEGER,
): boolean {
  return Number.isSafeInteger(value) && value > 0 && value <= maximum;
}

function bearer(value: unknown): value is string {
  // Some catalogs issue opaque tokens outside the usual base64url alphabet.
  return typeof value === 'string' && /^[\x21-\x7e]+$/.test(value);
}

function jwtExpiration(token: string): number | undefined {
  const parts = token.split('.');
  if (parts.length !== 3 || !parts[1] || !/^[A-Za-z0-9_-]+$/.test(parts[1])) {
    return;
  }
  try {
    const base64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
    const payload: unknown = JSON.parse(
      Buffer.from(base64, 'base64').toString('utf8'),
    );
    const seconds = isRecord(payload) ? payload.exp : undefined;
    if (
      typeof seconds === 'number' &&
      Number.isFinite(seconds) &&
      seconds >= 0 &&
      seconds <= Number.MAX_SAFE_INTEGER / millisecondsPerSecond
    ) {
      return seconds * millisecondsPerSecond;
    }
  } catch {
    // Opaque bearer tokens do not provide a JWT expiration hint.
  }
}

function cachedToken(
  value: string,
  issuedAt: number,
  lifetime: number,
  refreshToken?: string,
): AccessToken {
  const expiresAt = Math.min(
    issuedAt + lifetime,
    jwtExpiration(value) ?? Infinity,
  );
  return {
    value,
    refreshAt:
      expiresAt - Math.min(30_000, Math.max(0, (expiresAt - issuedAt) / 10)),
    ...(refreshToken === undefined ? {} : { refreshToken }),
  };
}

async function suppliedToken(source: TokenSource): Promise<string> {
  try {
    const token = typeof source === 'function' ? await source() : source;
    if (typeof token === 'string' && token.length > 0) {
      return token;
    }
  } catch {
    // A supplier error may include the source token.
  }
  throw restOAuth2Error(0, 'invalid_source_token');
}

function formEncode(value: string): string {
  return new URLSearchParams([['', value]]).toString().slice(1);
}

async function responseJson(
  response: Response,
  signal: AbortSignal,
): Promise<Record<string, unknown>> {
  try {
    const decoded: unknown = await awaitWithSignal(response.json(), signal);
    if (isRecord(decoded)) {
      return decoded;
    }
  } catch {
    signal.throwIfAborted();
  }
  return {};
}

export class RestOAuth2Session {
  readonly canRefresh: boolean;
  #url: URL;
  #settings: SessionSettings;
  #fetch: typeof fetch;
  #timeoutMs: number;
  #lifetime: number;
  #current: AccessToken | undefined;
  #pending: Promise<AccessToken> | undefined;
  #invalidated: AccessToken | undefined;
  #authenticateWithActor = false;

  constructor(
    base: URL,
    options: RestOAuth2Options,
    transport: typeof fetch = fetch,
    timeoutMs = 30_000,
  ) {
    this.#url = tokenEndpoint(base, options.tokenUrl);
    const resource = options.resource;
    const tokenHeaders = new Headers(options.tokenHeaders);
    if (tokenHeaders.has('authorization')) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'OAuth2 manages the token endpoint Authorization header',
      );
    }
    this.#settings = {
      ...options,
      tokenHeaders,
      ...(isArray(resource) && { resource: [...resource] }),
    };
    this.#fetch = transport;
    this.#timeoutMs = timeoutMs;
    this.#lifetime = options.tokenExpiresInMs ?? DEFAULT_LIFETIME;
    this.canRefresh = options.refresh ?? true;
    if (
      !positiveLifetime(this.#lifetime, Number.MAX_SAFE_INTEGER - Date.now())
    ) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Invalid OAuth2 token lifetime',
      );
    }
    if (
      options.clientAuth !== undefined &&
      options.clientAuth !== 'client_secret_basic' &&
      options.clientAuth !== 'client_secret_post'
    ) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Invalid OAuth2 client authentication method',
      );
    }
    if (
      (options.grantType !== 'token_exchange' ||
        options.clientId !== undefined ||
        options.clientSecret !== undefined) &&
      (!options.clientSecret ||
        (!options.clientId && (options.clientId !== undefined ||
          options.clientAuth !== 'client_secret_post')))
    ) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'OAuth2 client authentication needs an ID and secret',
      );
    }
    if (
      options.grantType === 'token_exchange' &&
      options.actorTokenType !== undefined &&
      options.actorToken === undefined
    ) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'OAuth2 actor token type requires an actor token',
      );
    }
    if (options.initialToken !== undefined) {
      if (!bearer(options.initialToken)) {
        throw catalogError(
          'AUTHENTICATION_FAILED',
          'Invalid initial OAuth2 bearer token',
        );
      }
      this.#current = cachedToken(
        options.initialToken,
        Date.now(),
        this.#lifetime,
      );
    }
  }

  invalidate(rejected: AccessToken): void {
    if (rejected === this.#current) {
      this.#invalidated = rejected;
    }
  }

  static scoped(
    base: URL,
    options: Extract<RestOAuth2Options, { grantType: 'token_exchange' }>,
    transport?: typeof fetch,
    timeoutMs?: number,
  ): RestOAuth2Session {
    const session = new RestOAuth2Session(base, options, transport, timeoutMs);
    session.#authenticateWithActor = true;
    return session;
  }

  scoped(subjectToken: string, subjectTokenType: string): RestOAuth2Session {
    const { scope, audience, resource, refresh, tokenHeaders } = this.#settings;
    return RestOAuth2Session.scoped(
      this.#url,
      {
        tokenUrl: this.#url,
        grantType: 'token_exchange',
        subjectToken,
        subjectTokenType,
        actorToken: async () => (await this.token()).value,
        tokenHeaders,
        ...(scope !== undefined && { scope }),
        ...(audience !== undefined && { audience }),
        ...(resource !== undefined && { resource }),
        ...(refresh !== undefined && { refresh }),
        tokenExpiresInMs: this.#lifetime,
      },
      this.#fetch,
      this.#timeoutMs,
    );
  }

  async token(signal?: AbortSignal): Promise<AccessToken> {
    signal?.throwIfAborted();
    const current = this.#current;
    if (
      current &&
      (!this.canRefresh ||
        (current !== this.#invalidated && Date.now() < current.refreshAt))
    ) {
      return current;
    }
    this.#pending ??= this.#renew(current?.refreshToken)
      .then(
        (token) => {
          this.#current = token;
          this.#invalidated = undefined;
          return token;
        },
        (error: unknown) => {
          if (error instanceof Error && error.name === 'TimeoutError') {
            throw restOAuth2Error(0, 'timeout');
          }
          throw error;
        },
      )
      .finally(() => {
        this.#pending = undefined;
      });
    return awaitWithSignal(this.#pending, signal);
  }

  async #renew(refreshToken?: string): Promise<AccessToken> {
    const timeout = restRequestTimeout(this.#timeoutMs);
    try {
      return await this.#renewWithSignal(refreshToken, timeout.signal);
    } catch (error) {
      if (timeout.signal.aborted) {
        throw restOAuth2Error(0, 'timeout');
      }
      throw error;
    } finally {
      timeout.clear();
    }
  }

  async #renewWithSignal(
    refreshToken: string | undefined,
    signal: AbortSignal,
  ): Promise<AccessToken> {
    if (refreshToken !== undefined) {
      try {
        return await this.#request(
          new URLSearchParams({
            grant_type: 'refresh_token',
            refresh_token: refreshToken,
          }),
          signal,
          refreshToken,
        );
      } catch (error) {
        if (
          !(error instanceof RestOAuth2Error) ||
          !['invalid_grant', 'unsupported_grant_type'].includes(error.code)
        ) {
          throw error;
        }
      }
    }
    const settings = this.#settings;
    const form = new URLSearchParams({ grant_type: CLIENT_CREDENTIALS });
    if (settings.grantType === 'token_exchange') {
      form.set('grant_type', TOKEN_EXCHANGE);
      form.set(
        'subject_token',
        await awaitWithSignal(suppliedToken(settings.subjectToken), signal),
      );
      form.set(
        'subject_token_type',
        settings.subjectTokenType ?? ACCESS_TOKEN_TYPE,
      );
      form.set(
        'requested_token_type',
        settings.requestedTokenType ?? ACCESS_TOKEN_TYPE,
      );
      if (settings.actorToken !== undefined) {
        form.set(
          'actor_token',
          await awaitWithSignal(suppliedToken(settings.actorToken), signal),
        );
        form.set(
          'actor_token_type',
          settings.actorTokenType ?? ACCESS_TOKEN_TYPE,
        );
      }
    }
    return this.#request(form, signal);
  }

  async #request(
    form: URLSearchParams,
    signal: AbortSignal,
    previousRefresh?: string,
  ): Promise<AccessToken> {
    const settings = this.#settings;
    const headers = new Headers(settings.tokenHeaders);
    headers.set('accept', 'application/json');
    headers.set('content-type', 'application/x-www-form-urlencoded');
    if (
      this.#authenticateWithActor &&
      settings.grantType === 'token_exchange' &&
      settings.actorToken !== undefined
    ) {
      const actor =
        form.get('actor_token') ??
        (await awaitWithSignal(suppliedToken(settings.actorToken), signal));
      if (!bearer(actor)) {
        throw restOAuth2Error(0, 'invalid_source_token');
      }
      headers.set('authorization', 'Bearer ' + actor);
    } else if (settings.clientSecret) {
      if (settings.clientAuth === 'client_secret_post') {
        if (settings.clientId !== undefined) {
          form.set('client_id', settings.clientId);
        }
        form.set('client_secret', settings.clientSecret);
      } else if (settings.clientId) {
        headers.set(
          'authorization',
          'Basic ' +
            Buffer.from(
              formEncode(settings.clientId) +
                ':' +
                formEncode(settings.clientSecret),
            ).toString('base64'),
        );
      }
    }
    if (settings.scope) {
      form.set('scope', settings.scope);
    }
    if (settings.audience) {
      form.set('audience', settings.audience);
    }
    for (const resource of typeof settings.resource === 'string'
      ? [settings.resource]
      : (settings.resource ?? [])) {
      form.append('resource', resource);
    }
    const issuedAt = Date.now();
    const transport = this.#fetch;
    let response: Response;
    try {
      response = await awaitWithSignal(
        transport(new URL(this.#url), {
          method: 'POST',
          headers,
          body: form.toString(),
          redirect: preventRedirects,
          signal,
        }),
        signal,
      );
    } catch {
      signal.throwIfAborted();
      throw restOAuth2Error(0, 'request_failed');
    }
    if (response.redirected || response.type === 'opaqueredirect') {
      void response.body?.cancel().catch(() => {});
      throw restOAuth2Error(response.status, 'unexpected_redirect');
    }
    const data = await responseJson(response, signal);
    return this.#readAccessToken(response, data, issuedAt, previousRefresh);
  }

  #readAccessToken(
    response: Response,
    data: Record<string, unknown>,
    issuedAt: number,
    previousRefresh: string | undefined,
  ): AccessToken {
    if (!response.ok) {
      const code =
        typeof data.error === 'string' && commonErrors.has(data.error)
          ? data.error
          : 'http_error';
      throw restOAuth2Error(response.status, code);
    }
    const token = data.access_token;
    let lifetime: number;
    if (data.expires_in === undefined) {
      lifetime = this.#lifetime;
    } else if (typeof data.expires_in === 'number') {
      lifetime = data.expires_in * millisecondsPerSecond;
    } else {
      lifetime = NaN;
    }
    if (
      !bearer(token) ||
      typeof data.token_type !== 'string' ||
      !['bearer', 'n_a'].includes(data.token_type.toLowerCase()) ||
      !positiveLifetime(lifetime, Number.MAX_SAFE_INTEGER - issuedAt) ||
      (data.refresh_token !== undefined &&
        (typeof data.refresh_token !== 'string' || !data.refresh_token))
    ) {
      throw restOAuth2Error(response.status, 'invalid_response');
    }
    if (
      Math.min(jwtExpiration(token) ?? Infinity, issuedAt + lifetime) <=
      Date.now()
    ) {
      throw restOAuth2Error(response.status, 'expired_response');
    }
    return cachedToken(
      token,
      issuedAt,
      lifetime,
      data.refresh_token ?? previousRefresh,
    );
  }
}
