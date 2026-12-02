import { catalogError, IcebergError, missingDependency } from '../errors.js';
import { isArray, isRecord } from '../../metadata/values.js';
import type { IcebergRestAuthorizationPrincipal } from './types.js';

type JoseModule = typeof import('jose');

const maxTokenBytes = 16 * 1024;
const maxRoles = 256;
const maxRoleIdLength = 1024;
const publicKeyAlgorithms = new Set([
  'RS256',
  'RS384',
  'RS512',
  'PS256',
  'PS384',
  'PS512',
  'ES256',
  'ES384',
  'ES512',
  'EdDSA',
]);

export interface IcebergRestOidcPrincipalResolverOptions {
  issuer: string;
  audience: string | readonly string[];
  jwksUrl: string | URL;
  subjectClaim?: string;
  rolesClaim?: string;
  algorithms?: readonly string[];
  clockToleranceSeconds?: number;
  jwksCacheMaxAgeMs?: number;
  jwksTimeoutMs?: number;
}

async function loadJose(): Promise<JoseModule> {
  try {
    return await import('jose');
  } catch (error) {
    throw missingDependency(error, 'jose');
  }
}

function secureUrl(value: string | URL, label: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch (cause) {
    throw catalogError('INVALID_ARGUMENT', `Invalid OIDC ${label}`, {
      cause,
    });
  }
  const loopback = url.hostname === 'localhost' ||
    url.hostname === '127.0.0.1' || url.hostname === '[::1]';
  if (
    (url.protocol !== 'https:' && !(loopback && url.protocol === 'http:')) ||
    url.username || url.password || url.hash
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      `OIDC ${label} must use HTTPS or loopback HTTP`,
    );
  }
  return url;
}

function configuredAudience(value: unknown): string | string[] {
  if (typeof value === 'string') {
    if (!value.trim()) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid OIDC audience');
    }
    return value;
  }
  const audience = stringArray(value);
  if (!audience?.length || audience.some((item) => !item.trim())) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid OIDC audience');
  }
  return audience;
}

function configuredClaimPath(value: unknown, defaultValue: string): string {
  const path = value ?? defaultValue;
  if (typeof path !== 'string' || !validClaimPath(path)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid OIDC claim path');
  }
  return path;
}

function configuredAlgorithms(value: unknown): string[] {
  if (value === undefined) {
    return [...publicKeyAlgorithms];
  }
  const algorithms = stringArray(value);
  if (
    !algorithms?.length ||
    algorithms.some((algorithm) => !publicKeyAlgorithms.has(algorithm))
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'OIDC algorithms must use public signing keys',
    );
  }
  return [...algorithms];
}

function stringArray(value: unknown): string[] | undefined {
  if (!isArray(value)) {
    return;
  }
  const result: string[] = [];
  for (const item of value) {
    if (typeof item !== 'string') {
      return;
    }
    result.push(item);
  }
  return result;
}

function boundedInteger(
  value: unknown,
  defaultValue: number,
  minimum: number,
  maximum: number,
  label: string,
): number {
  const result = value ?? defaultValue;
  if (
    typeof result !== 'number' || !Number.isSafeInteger(result) ||
    result < minimum || result > maximum
  ) {
    throw catalogError('INVALID_ARGUMENT', `Invalid OIDC ${label}`);
  }
  return result;
}

function configuredResolver(
  options: IcebergRestOidcPrincipalResolverOptions,
): {
  issuer: string;
  audience: string | string[];
  jwksUrl: URL;
  subjectClaim: string;
  rolesClaim: string;
  algorithms: string[];
  clockToleranceSeconds: number;
  jwksCacheMaxAgeMs: number;
  jwksTimeoutMs: number;
} {
  if (
    !options || typeof options !== 'object' ||
    typeof options.issuer !== 'string' || !options.issuer.trim()
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid OIDC principal resolver configuration',
    );
  }
  const issuer = options.issuer;
  const issuerUrl = secureUrl(issuer, 'issuer');
  if (issuerUrl.search) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid OIDC issuer');
  }
  const audience = configuredAudience(options.audience);
  const subjectClaim = configuredClaimPath(options.subjectClaim, 'sub');
  const rolesClaim = configuredClaimPath(options.rolesClaim, 'groups');
  const algorithms = configuredAlgorithms(options.algorithms);
  const clockToleranceSeconds = boundedInteger(
    options.clockToleranceSeconds,
    5,
    0,
    120,
    'clock tolerance',
  );
  const jwksCacheMaxAgeMs = boundedInteger(
    options.jwksCacheMaxAgeMs,
    5 * 60 * 1000,
    1000,
    Number.MAX_SAFE_INTEGER,
    'JWKS cache age',
  );
  const jwksTimeoutMs = boundedInteger(
    options.jwksTimeoutMs,
    5000,
    1,
    120_000,
    'JWKS timeout',
  );
  return {
    issuer,
    audience,
    jwksUrl: secureUrl(options.jwksUrl, 'JWKS URL'),
    subjectClaim,
    rolesClaim,
    algorithms,
    clockToleranceSeconds,
    jwksCacheMaxAgeMs,
    jwksTimeoutMs,
  };
}

function validClaimPath(value: string): boolean {
  return typeof value === 'string' && value.length > 0 &&
    value.length <= 256 && value.split('.').every((part) =>
      /^[A-Za-z0-9_-]+$/u.test(part)
    );
}

function claimAtPath(
  claims: Readonly<Record<string, unknown>>,
  path: string,
): unknown {
  let value: unknown = claims;
  for (const part of path.split('.')) {
    if (
      !isRecord(value) ||
      !Object.hasOwn(value, part)
    ) {
      return undefined;
    }
    value = value[part];
  }
  return value;
}

function bearerToken(request: Request): string {
  const header = request.headers.get('authorization') ?? '';
  const match = /^Bearer[ \t]+([^\s,]+)$/iu.exec(header);
  const token = match?.[1];
  if (
    !token || Buffer.byteLength(token) > maxTokenBytes ||
    !/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/u.test(token)
  ) {
    throw catalogError(
      'AUTHENTICATION_FAILED', 'A valid OIDC bearer token is required',
    );
  }
  return token;
}

function unavailableKeySource(error: unknown, jose: JoseModule): boolean {
  if (error instanceof jose.errors.JWKSTimeout || error instanceof TypeError) {
    return true;
  }
  if (error && typeof error === 'object' && 'code' in error) {
    return error.code === 'ERR_JWKS_INVALID' ||
      error.code === 'ERR_JWKS_MULTIPLE_MATCHING_KEYS';
  }
  return false;
}

function principalFromClaims(
  claims: Readonly<Record<string, unknown>>,
  issuer: string,
  subjectClaim: string,
  rolesClaim: string,
): IcebergRestAuthorizationPrincipal {
  const subject = claimAtPath(claims, subjectClaim);
  const roleValue = claimAtPath(claims, rolesClaim);
  if (
    typeof subject !== 'string' || !subject.trim() || subject.length > 1024
  ) {
    throw catalogError(
      'AUTHENTICATION_FAILED', 'OIDC token has no valid subject',
    );
  }
  let roles: string[] = [];
  if (roleValue !== undefined) {
    const roleNames = stringArray(roleValue);
    if (
      !roleNames || roleNames.length > maxRoles ||
      roleNames.some((role) =>
        !role.trim() || role.length > maxRoleIdLength
      )
    ) {
      throw catalogError(
        'AUTHENTICATION_FAILED', 'OIDC token has invalid role claims',
      );
    }
    roles = [...new Set(roleNames)];
  }
  return { id: issuer + '#' + subject, roles };
}

/**
 * Create a bearer-token resolver backed by the identity provider's JWKS.
 * The issuer, audience, signature, and expiration are checked for each token.
 */
export async function createIcebergRestOidcPrincipalResolver(
  input: IcebergRestOidcPrincipalResolverOptions,
): Promise<(request: Request) => Promise<IcebergRestAuthorizationPrincipal>> {
  const options = configuredResolver(input);
  const jose = await loadJose();
  const remoteJwks = jose.createRemoteJWKSet(options.jwksUrl, {
    cacheMaxAge: options.jwksCacheMaxAgeMs,
    timeoutDuration: options.jwksTimeoutMs,
  });
  return async (request) => {
    const token = bearerToken(request);
    let claims: Record<string, unknown>;
    try {
      const result = await jose.jwtVerify(token, remoteJwks, {
        issuer: options.issuer,
        audience: options.audience,
        algorithms: options.algorithms,
        clockTolerance: options.clockToleranceSeconds,
      });
      claims = result.payload;
      if (
        typeof claims.exp !== 'number' || !Number.isFinite(claims.exp)
      ) {
        throw catalogError(
          'AUTHENTICATION_FAILED', 'OIDC token has no valid expiration',
        );
      }
    } catch (error) {
      if (error instanceof IcebergError) {
        throw error;
      }
      if (unavailableKeySource(error, jose)) {
        throw catalogError(
          'SERVICE_UNAVAILABLE', 'OIDC signing keys are unavailable',
          { cause: error },
        );
      }
      throw catalogError(
        'AUTHENTICATION_FAILED', 'OIDC bearer token verification failed',
        { cause: error },
      );
    }
    return principalFromClaims(
      claims,
      options.issuer,
      options.subjectClaim,
      options.rolesClaim,
    );
  };
}
