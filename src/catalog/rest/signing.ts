import { IcebergError } from '../../errors.js';
import { array, object, string } from '../../metadata/index.js';
import { stringValues } from '../../metadata/values.js';

const methods = stringValues(
  'PUT', 'GET', 'HEAD', 'POST', 'DELETE', 'PATCH', 'OPTIONS',
);
type StorageSignMethod = (typeof methods)[number];

export interface RestStorageSignRequest {
  uri: string;
  region: string;
  method: StorageSignMethod;
  headers: Readonly<Record<string, readonly string[]>>;
  properties?: Readonly<Record<string, string>>;
  provider?: string;
  body?: string;
}

export interface RestStorageSignResult {
  uri: string;
  headers: Record<string, string[]>;
  cacheControl?: string;
}

export interface RestRemoteSigningConfig {
  properties: Record<string, string>;
  headers: Record<string, string[]>;
}

function headerMap(value: unknown): Record<string, string[]> {
  return Object.fromEntries(
    Object.entries(object(value, 'signing headers')).map(([key, value]) => [
      key,
      array(value, 'signing header values').map((value) =>
        string(value, 'signing header value'),
      ),
    ]),
  );
}

function properties(value: unknown): Record<string, string> {
  return Object.fromEntries(
    Object.entries(object(value ?? {}, 'signing properties')).map(
      ([key, value]) => [key, string(value, 'signing property')],
    ),
  );
}

function storageUri(value: unknown): string {
  const uri = string(value, 'storage signing URI');
  if (!URL.canParse(uri)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid storage signing URI');
  }
  return uri;
}

export function parseRemoteSigningConfig(
  value: unknown,
): RestRemoteSigningConfig {
  const config = object(value, 'remote signing config');
  return {
    properties: properties(config.properties),
    headers: headerMap(config.headers ?? {}),
  };
}

export function storageSignBody(
  request: RestStorageSignRequest,
  config?: RestRemoteSigningConfig,
): RestStorageSignRequest {
  if (!methods.includes(request.method)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported storage signing method',
    );
  }
  const options = { ...properties(request.properties), ...config?.properties };
  const body =
    request.body === undefined
      ? undefined
      : string(request.body, 'storage signing body');
  return {
    uri: storageUri(request.uri),
    region: string(request.region, 'storage signing region'),
    method: request.method,
    headers: headerMap(request.headers),
    ...(Object.keys(options).length > 0 && { properties: options }),
    ...(request.provider !== undefined && {
      provider: string(request.provider, 'storage signing provider'),
    }),
    ...(body && { body }),
  };
}

export function parseStorageSignResult(
  value: unknown,
  cacheControl?: string,
): RestStorageSignResult {
  const result = object(value, 'remote signing response');
  return {
    uri: storageUri(result.uri),
    headers: headerMap(result.headers),
    ...(cacheControl !== undefined && { cacheControl }),
  };
}
