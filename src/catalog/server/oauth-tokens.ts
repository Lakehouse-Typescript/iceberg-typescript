import type {
  IcebergRestServerOptions,
  IcebergRestOAuthTokenContext,
  IcebergRestOAuthTokenFailure,
  IcebergRestOAuthTokenGrant,
} from './types.js';
import { isRecord } from '../../metadata/schema/values.js';

const maxTokenRequestBytes = 64 * 1024;

type TokenRequestError =
  | 'invalid_request'
  | 'invalid_client'
  | 'unauthorized_client'
  | 'invalid_scope'
  | 'unsupported_grant_type';

function oauthError(
  error: TokenRequestError | 'server_error',
  status: number,
  description?: string,
): Response {
  return Response.json(
    { error, ...(description !== undefined && {
      error_description: description,
    }) },
    {
      status,
      headers: {
        'cache-control': 'no-store',
        pragma: 'no-cache',
        ...(status === 401 && {
          'www-authenticate': 'Basic realm="iceberg-catalog"',
        }),
      },
    },
  );
}

function formComponent(value: string): string {
  return decodeURIComponent(value.replaceAll('+', ' '));
}

function parseForm(source: string): Map<string, string> | undefined {
  const form = new Map<string, string>();
  for (const item of source.split('&')) {
    if (!item) {
      continue;
    }
    const separator = item.indexOf('=');
    let key: string;
    let value: string;
    try {
      key = formComponent(separator < 0 ? item : item.slice(0, separator));
      value = formComponent(separator < 0 ? '' : item.slice(separator + 1));
    } catch {
      return;
    }
    if (form.has(key)) {
      return;
    }
    form.set(key, value);
  }
  return form;
}

async function tokenForm(
  request: Request,
): Promise<Map<string, string> | null> {
  const contentType = request.headers.get('content-type') ?? '';
  if (
    contentType.split(';', 1)[0]?.trim().toLowerCase() !==
      'application/x-www-form-urlencoded'
  ) {
    return null;
  }
  const reader = request.body?.getReader();
  if (!reader) {
    return new Map();
  }
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let source = '';
  let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        source += decoder.decode();
        break;
      }
      bytes += value.byteLength;
      if (bytes > maxTokenRequestBytes) {
        void reader.cancel().catch(() => {});
        return null;
      }
      source += decoder.decode(value, { stream: true });
    }
  } catch {
    return null;
  } finally {
    reader.releaseLock();
  }
  return parseForm(source) ?? null;
}

function basicCredentials(
  request: Request,
): { clientId: string; clientSecret: string } | null | undefined {
  const authorization = request.headers.get('authorization');
  if (authorization === null) {
    return;
  }
  const match = /^Basic[ \t]+([A-Za-z0-9+/]+={0,2})$/iu.exec(authorization);
  const encoded = match?.[1];
  if (!encoded) {
    return null;
  }
  let value: string;
  try {
    value = new TextDecoder('utf-8', { fatal: true }).decode(
      Buffer.from(encoded, 'base64'),
    );
  } catch {
    return null;
  }
  const separator = value.indexOf(':');
  if (separator < 1) {
    return null;
  }
  try {
    const clientId = formComponent(value.slice(0, separator));
    const clientSecret = formComponent(value.slice(separator + 1));
    return clientId && clientSecret ? { clientId, clientSecret } : null;
  } catch {
    return null;
  }
}

function clientCredentials(
  request: Request,
  form: ReadonlyMap<string, string>,
):
  | { clientId: string; clientSecret: string }
  | { error: 'invalid_client' | 'invalid_request' } {
  const basic = basicCredentials(request);
  const bodyId = form.get('client_id');
  const bodySecret = form.get('client_secret');
  if (basic && (bodyId !== undefined || bodySecret !== undefined)) {
    return { error: 'invalid_request' };
  }
  if (basic === null) {
    return { error: 'invalid_client' };
  }
  if (basic) {
    return basic;
  }
  if ((bodyId === undefined) !== (bodySecret === undefined)) {
    return { error: 'invalid_request' };
  }
  return bodyId && bodySecret
    ? { clientId: bodyId, clientSecret: bodySecret }
    : { error: 'invalid_client' };
}

function tokenGrant(
  value: unknown,
): { accessToken: string; expiresIn: number; scope?: string } | undefined {
  if (!isRecord(value)) {
    return;
  }
  const accessToken = value.accessToken;
  const expiresIn = value.expiresIn;
  const scope = value.scope;
  if (
    typeof accessToken !== 'string' || !accessToken ||
    Buffer.byteLength(accessToken) > maxTokenRequestBytes ||
    typeof expiresIn !== 'number' ||
    !Number.isSafeInteger(expiresIn) || expiresIn < 1 ||
    (scope !== undefined && typeof scope !== 'string')
  ) {
    return;
  }
  return {
    accessToken,
    expiresIn,
    ...(scope !== undefined && { scope }),
  };
}

function tokenFailure(
  value: unknown,
): IcebergRestOAuthTokenFailure | undefined {
  if (!isRecord(value)) {
    return;
  }
  const error = value.error;
  const errorDescription = value.errorDescription;
  if (
    error !== 'invalid_client' &&
    error !== 'unauthorized_client' &&
    error !== 'invalid_scope'
  ) {
    return;
  }
  if (
    errorDescription !== undefined &&
    (typeof errorDescription !== 'string' ||
      errorDescription.length > 1024)
  ) {
    return;
  }
  return {
    error,
    ...(errorDescription !== undefined && {
      errorDescription,
    }),
  };
}

export async function issueOAuthToken(
  issueToken: IcebergRestServerOptions['issueOAuthToken'],
  request: Request,
): Promise<Response> {
  const form = await tokenForm(request);
  if (form === null || !form.get('grant_type')) {
    return oauthError('invalid_request', 400);
  }
  if (form.get('grant_type') !== 'client_credentials') {
    return oauthError('unsupported_grant_type', 400);
  }
  const credentials = clientCredentials(request, form);
  if ('error' in credentials) {
    return oauthError(
      credentials.error,
      credentials.error === 'invalid_client' ? 401 : 400,
    );
  }
  if (!issueToken) {
    return oauthError('server_error', 503);
  }
  const scope = form.get('scope');
  const tokenContext: IcebergRestOAuthTokenContext = {
    request,
    grantType: 'client_credentials',
    ...credentials,
    ...(scope !== undefined && { scope }),
  };
  let issued:
    | IcebergRestOAuthTokenGrant
    | IcebergRestOAuthTokenFailure
    | undefined;
  try {
    issued = await issueToken(tokenContext);
  } catch {
    return oauthError('server_error', 503);
  }
  if (issued === undefined) {
    return oauthError('invalid_client', 401);
  }
  const failure = tokenFailure(issued);
  if (failure) {
    return oauthError(
      failure.error,
      failure.error === 'invalid_client' ? 401 : 400,
      failure.errorDescription,
    );
  }
  const result = tokenGrant(issued);
  if (!result) {
    return oauthError('server_error', 503);
  }
  return Response.json(
    {
      access_token: result.accessToken,
      token_type: 'bearer',
      expires_in: result.expiresIn,
      ...(result.scope !== undefined && { scope: result.scope }),
    },
    {
      headers: {
        'cache-control': 'no-store',
        pragma: 'no-cache',
      },
    },
  );
}
