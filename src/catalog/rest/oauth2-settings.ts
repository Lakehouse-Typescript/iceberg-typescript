import { IcebergError } from '../../errors.js';
import { secureAuthUrl } from './transport/paths.js';
export type TokenSource = string | (() => string | Promise<string>);
type ClientAuth = 'client_secret_basic' | 'client_secret_post';

interface OAuth2Settings {
  tokenUrl: string | URL;
  /** Extra headers for the token endpoint, such as a realm selector. */
  tokenHeaders?: NonNullable<RequestInit['headers']>;
  clientAuth?: ClientAuth;
  scope?: string;
  audience?: string;
  resource?: string | readonly string[];
  initialToken?: string;
  tokenExpiresInMs?: number;
  refresh?: boolean;
}

export type RestOAuth2Options = OAuth2Settings &
  (
    | {
        grantType?: 'client_credentials';
        clientId?: string;
        clientSecret: string;
      }
    | {
        grantType: 'token_exchange';
        clientId?: string;
        clientSecret?: string;
        subjectToken: TokenSource;
        subjectTokenType?: string;
        actorToken?: TokenSource;
        actorTokenType?: string;
        requestedTokenType?: string;
      }
  );

const scopedTokenTypes = [
  'id_token',
  'access_token',
  'jwt',
  'saml2',
  'saml1',
].map((type) => `urn:ietf:params:oauth:token-type:${type}`);

export function scopedOAuth2Subject(
  config: Readonly<Record<string, string>>,
): { token: string; type: string } | undefined {
  for (const type of scopedTokenTypes) {
    const token = config[type];
    if (token !== undefined) {
      return { token, type };
    }
  }
}

export function tokenEndpoint(origin: URL, input: string | URL): URL {
  if (typeof input === 'string' && !input.trim()) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'OAuth2 needs an explicit token URL',
    );
  }
  const url = new URL(input, origin);
  if (
    !secureAuthUrl(origin) ||
    !secureAuthUrl(url) ||
    url.username ||
    url.password ||
    url.hash
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'OAuth2 requires HTTPS or loopback HTTP URLs without embedded ' +
        'credentials or fragments',
    );
  }
  if (
    typeof input === 'string' &&
    !URL.canParse(input) &&
    url.origin !== origin.origin
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A relative OAuth2 token URL must use the catalog origin',
    );
  }
  return url;
}

export const legacyOAuth2TokenPath = 'v1/oauth/tokens';

export function oauth2Properties(
  properties: Readonly<Record<string, string>>,
): RestOAuth2Options | undefined {
  const credential = properties.credential;
  if (credential === undefined) {
    return;
  }
  const split = credential.indexOf(':');
  if (!credential || split === 0 || split === credential.length - 1) {
    throw new IcebergError(
      'AUTHENTICATION_FAILED',
      'OAuth2 credential must contain a client secret',
    );
  }
  const lifetime = properties['token-expires-in-ms'];
  const refresh = properties['token-refresh-enabled'];
  if (refresh !== undefined && !/^(true|false)$/i.test(refresh)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid OAuth2 refresh setting',
    );
  }
  return {
    tokenUrl: properties['oauth2-server-uri'] ?? legacyOAuth2TokenPath,
    ...(split >= 0 && { clientId: credential.slice(0, split) }),
    clientSecret: credential.slice(split + 1),
    clientAuth: 'client_secret_post',
    scope: properties.scope ?? 'catalog',
    ...(properties.audience !== undefined && { audience: properties.audience }),
    ...(properties.resource !== undefined && { resource: properties.resource }),
    ...(properties.token !== undefined && { initialToken: properties.token }),
    ...(lifetime !== undefined && {
      tokenExpiresInMs: lifetime.trim() ? Number(lifetime) : NaN,
    }),
    ...(refresh !== undefined && { refresh: refresh.toLowerCase() === 'true' }),
  };
}
