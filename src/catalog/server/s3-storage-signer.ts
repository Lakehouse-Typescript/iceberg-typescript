import { catalogError, missingDependency } from '../errors.js';
import { nullPrototypeRecord } from '../../metadata/values.js';
import type { S3Credentials } from '../../io/s3/types.js';
import { s3Endpoint, s3Prefix } from '../../io/s3/location.js';
import type { IcebergRestStorageSignContext } from './types.js';

export type S3SignerSetting<Value> = Value | ((
  context: IcebergRestStorageSignContext,
) => Value | Promise<Value>);

function isSettingResolver<Value>(
  value: unknown,
): value is (
  context: IcebergRestStorageSignContext,
) => Value | Promise<Value> {
  return typeof value === 'function';
}

export interface S3StorageRequestSignerOptions {
  /** Resolve credentials for the warehouse or trusted request context. */
  credentials: (
    context: IcebergRestStorageSignContext,
  ) => S3Credentials | Promise<S3Credentials>;
  /** Defaults to the storage region supplied by the client. */
  region?: S3SignerSetting<string>;
  /** Set this for S3-compatible services. AWS endpoints work by default. */
  endpoint?: S3SignerSetting<string | URL | undefined>;
  /** Use path-style addressing; defaults to virtual-host style. */
  pathStyle?: S3SignerSetting<boolean>;
}

async function dependency<Value>(
  name: string,
  load: () => Promise<Value>,
): Promise<Value> {
  try {
    return await load();
  } catch (error) {
    throw missingDependency(error, name);
  }
}

async function loadSigning() {
  const [{ Hash }, { HttpRequest }, { SignatureV4 }] = await Promise.all([
    dependency('@smithy/hash-node', () => import('@smithy/hash-node')),
    dependency('@smithy/protocol-http', () => import('@smithy/protocol-http')),
    dependency('@smithy/signature-v4', () => import('@smithy/signature-v4')),
  ]);
  return { Hash, HttpRequest, SignatureV4 };
}

let signing: ReturnType<typeof loadSigning> | undefined;

async function setting<Value>(
  value: S3SignerSetting<Value> | undefined,
  context: IcebergRestStorageSignContext,
): Promise<Value | undefined> {
  if (isSettingResolver<Value>(value)) {
    return await value(context);
  }
  return value;
}

function rawPath(uri: string): string {
  const match = /^[a-z][a-z\d+.-]*:\/\/[^/?#]*(\/[^?#]*)?/iu.exec(uri);
  return match?.[1] ?? '/';
}

function decodedPath(path: string): string {
  let decoded: string;
  try {
    decoded = decodeURIComponent(path);
  } catch (cause) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid encoded S3 request path', { cause },
    );
  }
  if (decoded.split('/').some((part) => part === '.' || part === '..')) {
    throw catalogError(
      'ACCESS_DENIED', 'S3 signing paths cannot contain dot segments',
    );
  }
  return decoded;
}

function awsS3Hosts(region: string): readonly string[] {
  const domain = region.startsWith('cn-')
    ? 'amazonaws.com.cn'
    : 'amazonaws.com';
  return [
    `s3.${region}.${domain}`,
    `s3-${region}.${domain}`,
    `s3.dualstack.${region}.${domain}`,
    `s3.${domain}`,
    `s3-accelerate.${domain}`,
    `s3-accelerate.dualstack.${domain}`,
  ];
}

function sameSchemeAndPort(left: URL, right: URL): boolean {
  return left.protocol === right.protocol &&
    left.port === right.port;
}

function objectKeyForRequest(
  uri: URL,
  requestUri: string,
  bucket: string,
  region: string,
  endpoint: URL | undefined,
  pathStyle: boolean,
): string {
  const path = decodedPath(rawPath(requestUri));
  if (endpoint) {
    if (!sameSchemeAndPort(uri, endpoint)) {
      throw catalogError(
        'ACCESS_DENIED', 'S3 signing request uses an unexpected endpoint',
      );
    }
    if (pathStyle) {
      if (uri.hostname !== endpoint.hostname) {
        throw catalogError(
          'ACCESS_DENIED', 'S3 signing request uses an unexpected endpoint',
        );
      }
      const base = decodedPath(endpoint.pathname).replace(/\/+$/u, '');
      let relative: string | undefined;
      if (base) {
        if (path.startsWith(base + '/')) {
          relative = path.slice(base.length + 1);
        }
      } else {
        relative = path.replace(/^\/+/, '');
      }
      const separator = relative?.indexOf('/') ?? -1;
      if (
        relative === undefined || separator < 1 ||
        relative.slice(0, separator) !== bucket
      ) {
        throw catalogError(
          'ACCESS_DENIED', 'S3 signing request is outside the table location',
        );
      }
      return relative.slice(separator + 1);
    }
    if (
      endpoint.pathname !== '/' ||
      uri.hostname !== `${bucket}.${endpoint.hostname}`
    ) {
      throw catalogError(
        'ACCESS_DENIED', 'S3 signing request uses an unexpected bucket',
      );
    }
    return path.replace(/^\/+/, '');
  }

  if (uri.protocol !== 'https:' || uri.port) {
    throw catalogError(
      'ACCESS_DENIED', 'AWS S3 signing requires HTTPS',
    );
  }
  const hosts = awsS3Hosts(region);
  if (hosts.includes(uri.hostname)) {
    const relative = path.replace(/^\/+/, '');
    const separator = relative.indexOf('/');
    if (
      separator < 1 || relative.slice(0, separator) !== bucket
    ) {
      throw catalogError(
        'ACCESS_DENIED', 'S3 signing request is outside the table location',
      );
    }
    return relative.slice(separator + 1);
  }
  const virtualHost = hosts.find(
    (host) => uri.hostname === `${bucket}.${host}`,
  );
  if (virtualHost) {
    return path.replace(/^\/+/, '');
  }
  throw catalogError(
    'ACCESS_DENIED', 'S3 signing request uses an unexpected endpoint',
  );
}

function requestHeaders(
  headers: Readonly<Record<string, readonly string[]>>,
  host: string,
): Record<string, string> {
  const allowed = new Set([
    'content-length',
    'content-type',
    'host',
    'if-match',
    'if-none-match',
    'range',
    'x-amz-content-sha256',
    'x-amz-meta-iceberg-upload-id',
  ]);
  const result: Record<string, string> = {};
  for (const [name, values] of Object.entries(headers)) {
    const normalized = name.toLowerCase();
    if (!allowed.has(normalized)) {
      throw catalogError(
        'ACCESS_DENIED', 'S3 signing request contains an unsupported header',
      );
    }
    if (Object.hasOwn(result, normalized)) {
      throw catalogError(
        'INVALID_ARGUMENT', 'S3 signing request contains duplicate headers',
      );
    }
    if (values.length !== 1) {
      throw catalogError(
        'INVALID_ARGUMENT', 'S3 signing headers must have one value',
      );
    }
    const value = values.join(', ');
    if (normalized === 'host' && value.toLowerCase() !== host.toLowerCase()) {
      throw catalogError(
        'INVALID_ARGUMENT', 'S3 signing host does not match its URI',
      );
    }
    result[normalized] = value;
  }
  result.host = host;
  return result;
}

function assertQueryParameters(uri: URL, method: string): void {
  const query = [...uri.searchParams];
  let operation: string | undefined;
  switch (method) {
    case 'GET':
      operation = 'GetObject';
      break;
    case 'PUT':
      operation = 'PutObject';
      break;
    case 'DELETE':
      operation = 'DeleteObject';
      break;
  }
  if (
    (operation === undefined && query.length !== 0) ||
    (operation !== undefined && (
      query.length !== 1 || query[0]?.[0] !== 'x-id' ||
      query[0]?.[1] !== operation
    ))
  ) {
    throw catalogError(
      'ACCESS_DENIED',
      'S3 signing request contains an unsupported query parameter',
    );
  }
}

function assertTablePath(tableLocation: string, key: string): void {
  const location = s3Prefix(tableLocation, 'table location');
  const root = location.Key.replace(/\/+$/u, '');
  if (!root || !key.startsWith(root + '/')) {
    throw catalogError(
      'ACCESS_DENIED', 'S3 signing request is outside the table location',
    );
  }
}

/**
 * Create a SigV4 signer for the Iceberg REST server's table signing endpoint.
 * The credential resolver runs after table authorization and receives the
 * selected table, so multi-warehouse deployments can keep credentials scoped.
 */
export function createS3StorageRequestSigner(
  options: S3StorageRequestSignerOptions,
): (context: IcebergRestStorageSignContext) => Promise<{
  uri: string;
  headers: Record<string, string[]>;
  cacheControl: 'no-cache';
}> {
  if (!options || typeof options !== 'object' ||
    typeof options.credentials !== 'function') {
    throw catalogError(
      'INVALID_ARGUMENT', 'An S3 credential resolver is required',
    );
  }
  return async (context) => {
    context.request.signal.throwIfAborted();
    const input = context.signingRequest;
    if (input.provider !== 's3') {
      throw catalogError(
        'UNSUPPORTED_FEATURE', 'The S3 signer only accepts S3 requests',
      );
    }
    if (!['GET', 'HEAD', 'PUT', 'DELETE'].includes(input.method)) {
      throw catalogError(
        'UNSUPPORTED_FEATURE', 'Unsupported S3 signing method',
      );
    }
    const region = await setting(options.region, context) ?? input.region;
    if (!region || region !== input.region) {
      throw catalogError(
        'INVALID_ARGUMENT', 'S3 signing region does not match the request',
      );
    }
    const endpointSetting = await setting(options.endpoint, context);
    const endpoint = endpointSetting === undefined
      ? undefined
      : s3Endpoint(endpointSetting);
    const pathStyle = await setting(options.pathStyle, context) ?? false;
    if (!['http:', 'https:'].includes(new URL(input.uri).protocol)) {
      throw catalogError(
        'INVALID_ARGUMENT', 'S3 signing requires an HTTP(S) URI',
      );
    }
    const uri = new URL(input.uri);
    if (uri.username || uri.password || uri.hash) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid S3 signing URI',
      );
    }
    assertQueryParameters(uri, input.method);
    const tableLocation = s3Prefix(context.tableLocation, 'table location');
    const key = objectKeyForRequest(
      uri,
      input.uri,
      tableLocation.Bucket,
      region,
      endpoint,
      pathStyle,
    );
    assertTablePath(context.tableLocation, key);

    const credentials = await options.credentials(context);
    context.request.signal.throwIfAborted();
    if (
      !credentials?.accessKeyId || !credentials.secretAccessKey ||
      (credentials.expiration &&
        (!Number.isFinite(credentials.expiration.getTime()) ||
          credentials.expiration.getTime() <= Date.now()))
    ) {
      throw catalogError(
        'AUTHENTICATION_FAILED', 'S3 signing credentials are unavailable',
      );
    }
    const { Hash, HttpRequest, SignatureV4 } = await (signing ??=
      loadSigning());
    const query = nullPrototypeRecord<string[]>();
    for (const [name, value] of uri.searchParams) {
      (query[name] ??= []).push(value);
    }
    const request = new HttpRequest({
      protocol: uri.protocol,
      hostname: uri.hostname,
      ...(uri.port && { port: Number(uri.port) }),
      method: input.method,
      path: rawPath(input.uri),
      query,
      ...(input.body !== undefined && { body: input.body }),
      headers: requestHeaders(input.headers, uri.host),
    });
    const signer = new SignatureV4({
      service: 's3',
      region,
      credentials,
      sha256: Hash.bind(null, 'sha256'),
    });
    const signed = await signer.sign(request);
    context.request.signal.throwIfAborted();
    const signedHeaders = Object.fromEntries(
      Object.entries(signed.headers)
        .filter(([name]) => name.toLowerCase() !== 'host')
        .map(([name, value]) => [name, [value]]),
    );
    return {
      uri: input.uri,
      headers: signedHeaders,
      cacheControl: 'no-cache',
    };
  };
}

