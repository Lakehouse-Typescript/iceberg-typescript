import {
  constants as cryptoConstants,
  createPublicKey,
  verify as verifySignature,
  type JsonWebKey,
} from 'node:crypto';
import { isArray, isRecord } from '../../metadata/schema/values.js';

const supportedAlgorithms = new Set([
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
  'Ed25519',
  'Ed448',
]);
const ecCurves: Readonly<Record<string, string>> = {
  ES256: 'P-256',
  ES384: 'P-384',
  ES512: 'P-521',
};
const ecSignatureLengths: Readonly<Record<string, number>> = {
  ES256: 64,
  ES384: 96,
  ES512: 132,
};
const jwksRefreshCooldownMs = 30_000;
const jwksStaleGraceMs = 5 * 60_000;

interface OidcJwtVerifierOptions {
  issuer: string;
  audience: string | readonly string[];
  algorithms: readonly string[];
  clockToleranceSeconds: number;
  jwksCacheMaxAgeMs: number;
  jwksTimeoutMs: number;
}

interface ParsedJwt {
  protectedHeader: Record<string, unknown>;
  payload: Record<string, unknown>;
  algorithm: string;
  signingInput: Buffer;
  signature: Buffer;
}

export interface VerifiedOidcJwt {
  protectedHeader: Record<string, unknown>;
  payload: Record<string, unknown>;
}

export class OidcJwksUnavailable extends Error {
  constructor() {
    super('OIDC signing keys are unavailable');
    this.name = 'OidcJwksUnavailable';
  }
}

export class OidcJwksAmbiguous extends Error {
  constructor() {
    super('OIDC signing key is ambiguous');
    this.name = 'OidcJwksAmbiguous';
  }
}

export function isSupportedOidcJwtAlgorithm(algorithm: string): boolean {
  return supportedAlgorithms.has(algorithm);
}

export function getSupportedOidcJwtAlgorithms(): string[] {
  return [...supportedAlgorithms];
}

function decodeBase64Url(segment: string): Buffer | undefined {
  if (!/^[A-Za-z0-9_-]+$/u.test(segment)) {
    return;
  }
  const value = Buffer.from(segment, 'base64url');
  return value.toString('base64url') === segment ? value : undefined;
}

function decodeJsonRecord(
  segment: string,
): Record<string, unknown> | undefined {
  const value = decodeBase64Url(segment);
  if (!value) {
    return;
  }
  try {
    const parsed: unknown = JSON.parse(
      new TextDecoder('utf-8', { fatal: true }).decode(value),
    );
    return isRecord(parsed) ? parsed : undefined;
  } catch {
    return;
  }
}

function parseJwt(token: string): ParsedJwt | undefined {
  const segments = token.split('.');
  if (
    segments.length !== 3 ||
    !segments[0] || !segments[1] || !segments[2]
  ) {
    return;
  }
  const protectedHeader = decodeJsonRecord(segments[0]);
  const payload = decodeJsonRecord(segments[1]);
  const signature = decodeBase64Url(segments[2]);
  if (!protectedHeader || !payload || !signature) {
    return;
  }
  if (
    Object.hasOwn(protectedHeader, 'crit') ||
    Object.hasOwn(protectedHeader, 'b64') ||
    typeof protectedHeader.alg !== 'string' ||
    (protectedHeader.kid !== undefined &&
      (typeof protectedHeader.kid !== 'string' ||
        protectedHeader.kid.length === 0))
  ) {
    return;
  }
  return {
    protectedHeader,
    payload,
    algorithm: protectedHeader.alg,
    signingInput: Buffer.from(segments[0] + '.' + segments[1]),
    signature,
  };
}

function jwkCanVerify(
  jwk: Record<string, unknown>,
  algorithm: string,
): boolean {
  if (jwk.use !== undefined && jwk.use !== 'sig') {
    return false;
  }
  if (jwk.alg !== undefined && jwk.alg !== algorithm) {
    return false;
  }
  if (Object.hasOwn(jwk, 'kid') && typeof jwk.kid !== 'string') {
    return false;
  }
  if (
    jwk.key_ops !== undefined &&
    (!Array.isArray(jwk.key_ops) || !jwk.key_ops.includes('verify'))
  ) {
    return false;
  }
  return true;
}

function matchesEdDsaCurve(algorithm: string, curve: unknown): boolean {
  if (algorithm === 'Ed25519') {
    return curve === 'Ed25519';
  }
  if (algorithm === 'Ed448') {
    return curve === 'Ed448';
  }
  return algorithm === 'EdDSA' &&
    (curve === 'Ed25519' || curve === 'Ed448');
}

function jwkAllowsVerification(
  jwk: Record<string, unknown>,
  algorithm: string,
): boolean {
  if (!jwkCanVerify(jwk, algorithm)) {
    return false;
  }
  if (algorithm.startsWith('RS') || algorithm.startsWith('PS')) {
    return jwk.kty === 'RSA' && typeof jwk.n === 'string' &&
      typeof jwk.e === 'string' &&
      !['d', 'p', 'q', 'dp', 'dq', 'qi', 'oth', 'k'].some((name) =>
        Object.hasOwn(jwk, name));
  }
  if (algorithm.startsWith('ES')) {
    return jwk.kty === 'EC' && jwk.crv === ecCurves[algorithm] &&
      typeof jwk.x === 'string' && typeof jwk.y === 'string' &&
      !Object.hasOwn(jwk, 'd');
  }
  return jwk.kty === 'OKP' &&
    matchesEdDsaCurve(algorithm, jwk.crv) &&
    typeof jwk.x === 'string' && !Object.hasOwn(jwk, 'd');
}

function findMatchingKeys(
  keys: readonly unknown[],
  protectedHeader: Record<string, unknown>,
  algorithm: string,
): Record<string, unknown>[] {
  return keys.filter((key): key is Record<string, unknown> => {
    if (!isRecord(key) || !jwkAllowsVerification(key, algorithm)) {
      return false;
    }
    return protectedHeader.kid === undefined || key.kid === protectedHeader.kid;
  });
}

async function fetchJwks(
  uri: URL,
  timeoutMs: number,
): Promise<readonly unknown[]> {
  let response: Response;
  try {
    response = await fetch(uri, {
      headers: { accept: 'application/json, application/jwk-set+json' },
      signal: AbortSignal.timeout(timeoutMs),
      redirect: 'error',
    });
  } catch {
    throw new OidcJwksUnavailable();
  }
  if (!response.ok) {
    throw new OidcJwksUnavailable();
  }
  let value: unknown;
  try {
    value = await response.json();
  } catch {
    throw new OidcJwksUnavailable();
  }
  if (
    !isRecord(value) || !Array.isArray(value.keys) ||
    value.keys.some((key: unknown) => !isRecord(key) ||
      typeof key.kty !== 'string')
  ) {
    throw new OidcJwksUnavailable();
  }
  return value.keys;
}

function createJwksResolver(
  uri: URL,
  cacheMaxAgeMs: number,
  timeoutMs: number,
) {
  let cachedKeys: readonly unknown[] | undefined;
  let cachedAt = 0;
  let lastSuccessfulFetchAt = 0;
  let pendingFetch: Promise<readonly unknown[]> | undefined;

  async function loadKeys(forceRefresh: boolean): Promise<readonly unknown[]> {
    const now = Date.now();
    if (cachedKeys && !forceRefresh && now - cachedAt < cacheMaxAgeMs) {
      return cachedKeys;
    }
    if (
      cachedKeys && forceRefresh &&
      now - lastSuccessfulFetchAt < jwksRefreshCooldownMs
    ) {
      return cachedKeys;
    }
    if (pendingFetch) {
      return pendingFetch;
    }
    const currentFetch = (async () => {
      try {
        const keys = await fetchJwks(uri, timeoutMs);
        cachedKeys = keys;
        cachedAt = Date.now();
        lastSuccessfulFetchAt = cachedAt;
        return keys;
      } catch (error) {
        if (
          cachedKeys &&
          Date.now() <= cachedAt + cacheMaxAgeMs + jwksStaleGraceMs
        ) {
          return cachedKeys;
        }
        throw error;
      }
    })();
    pendingFetch = currentFetch;
    try {
      return await currentFetch;
    } finally {
      if (pendingFetch === currentFetch) {
        pendingFetch = undefined;
      }
    }
  }

  return async function resolveKey(
    protectedHeader: Record<string, unknown>,
    algorithm: string,
  ): Promise<Record<string, unknown> | undefined> {
    let keys = await loadKeys(false);
    let matches = findMatchingKeys(keys, protectedHeader, algorithm);
    if (matches.length === 0) {
      keys = await loadKeys(true);
      matches = findMatchingKeys(keys, protectedHeader, algorithm);
    }
    if (matches.length > 1) {
      throw new OidcJwksAmbiguous();
    }
    return matches[0];
  };
}

function importPublicKey(
  jwk: Record<string, unknown>,
  algorithm: string,
) {
  function stringField(name: string): string {
    const value = jwk[name];
    if (typeof value !== 'string') {
      throw new TypeError('OIDC public key field must be a string: ' + name);
    }
    return value;
  }

  let key: JsonWebKey;
  if (algorithm.startsWith('RS') || algorithm.startsWith('PS')) {
    key = { kty: 'RSA', n: stringField('n'), e: stringField('e') };
  } else if (algorithm.startsWith('ES')) {
    key = {
      kty: 'EC',
      crv: stringField('crv'),
      x: stringField('x'),
      y: stringField('y'),
    };
  } else {
    key = {
      kty: 'OKP',
      crv: stringField('crv'),
      x: stringField('x'),
    };
  }
  const publicKey = createPublicKey({ key, format: 'jwk' });
  if (
    (algorithm.startsWith('RS') || algorithm.startsWith('PS')) &&
    (publicKey.asymmetricKeyDetails?.modulusLength ?? 0) < 2048
  ) {
    throw new TypeError('OIDC RSA keys must be at least 2048 bits');
  }
  return publicKey;
}

function hashForAlgorithm(algorithm: string): string {
  if (algorithm.endsWith('256')) {
    return 'sha256';
  }
  if (algorithm.endsWith('384')) {
    return 'sha384';
  }
  if (algorithm.endsWith('512')) {
    return 'sha512';
  }
  return 'sha512';
}

function verifySignatureForAlgorithm(
  algorithm: string,
  publicKey: ReturnType<typeof createPublicKey>,
  signingInput: Buffer,
  signature: Buffer,
): boolean {
  if (
    algorithm === 'EdDSA' || algorithm === 'Ed25519' ||
    algorithm === 'Ed448'
  ) {
    const keyType = publicKey.asymmetricKeyType;
    if (
      (algorithm === 'Ed25519' && keyType !== 'ed25519') ||
      (algorithm === 'Ed448' && keyType !== 'ed448')
    ) {
      return false;
    }
    const expectedLength = keyType === 'ed448' ? 114 : 64;
    return signature.length === expectedLength &&
      verifySignature(null, signingInput, publicKey, signature);
  }
  const hash = hashForAlgorithm(algorithm);
  if (algorithm.startsWith('PS')) {
    return verifySignature(hash, signingInput, {
      key: publicKey,
      padding: cryptoConstants.RSA_PKCS1_PSS_PADDING,
      saltLength: cryptoConstants.RSA_PSS_SALTLEN_DIGEST,
    }, signature);
  }
  if (algorithm.startsWith('ES')) {
    return signature.length === ecSignatureLengths[algorithm] &&
      verifySignature(hash, signingInput, {
        key: publicKey,
        dsaEncoding: 'ieee-p1363',
      }, signature);
  }
  return verifySignature(hash, signingInput, publicKey, signature);
}

function claimsMatch(
  payload: Record<string, unknown>,
  options: OidcJwtVerifierOptions,
): boolean {
  if (payload.iss !== options.issuer) {
    return false;
  }
  let tokenAudiences: readonly string[] | undefined;
  if (typeof payload.aud === 'string') {
    tokenAudiences = [payload.aud];
  } else if (isArray(payload.aud)) {
    const audiences: string[] = [];
    for (const audience of payload.aud) {
      if (typeof audience !== 'string') {
        return false;
      }
      audiences.push(audience);
    }
    tokenAudiences = audiences;
  }
  const expectedAudiences = typeof options.audience === 'string'
    ? [options.audience]
    : options.audience;
  if (
    !tokenAudiences ||
    !expectedAudiences.some((audience) => tokenAudiences.includes(audience))
  ) {
    return false;
  }
  const nowSeconds = Date.now() / 1000;
  if (
    (Object.hasOwn(payload, 'exp') &&
      (typeof payload.exp !== 'number' || !Number.isFinite(payload.exp) ||
        payload.exp <= nowSeconds - options.clockToleranceSeconds)) ||
    (Object.hasOwn(payload, 'nbf') &&
      (typeof payload.nbf !== 'number' || !Number.isFinite(payload.nbf) ||
        payload.nbf > nowSeconds + options.clockToleranceSeconds))
  ) {
    return false;
  }
  return true;
}

export function createOidcJwtVerifier(
  uri: URL,
  options: OidcJwtVerifierOptions,
): (token: string) => Promise<VerifiedOidcJwt | undefined> {
  const resolveKey = createJwksResolver(
    uri,
    options.jwksCacheMaxAgeMs,
    options.jwksTimeoutMs,
  );
  return async function verify(token: string) {
    const jwt = parseJwt(token);
    if (!jwt) {
      return;
    }
    const algorithm = jwt.algorithm;
    if (
      !supportedAlgorithms.has(algorithm) ||
      !options.algorithms.includes(algorithm)
    ) {
      return;
    }
    const jwk = await resolveKey(jwt.protectedHeader, algorithm);
    if (!jwk) {
      return;
    }
    let publicKey: ReturnType<typeof createPublicKey>;
    try {
      publicKey = importPublicKey(jwk, algorithm);
    } catch {
      throw new OidcJwksUnavailable();
    }
    let valid = false;
    try {
      valid = verifySignatureForAlgorithm(
        algorithm,
        publicKey,
        jwt.signingInput,
        jwt.signature,
      );
    } catch {
      return;
    }
    return valid && claimsMatch(jwt.payload, options)
      ? { protectedHeader: jwt.protectedHeader, payload: jwt.payload }
      : undefined;
  };
}
