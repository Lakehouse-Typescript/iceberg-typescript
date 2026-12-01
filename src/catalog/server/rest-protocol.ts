import { getIcebergErrorCode, IcebergError } from '../../errors.js';
import type { IcebergErrorCode } from '../../errors.js';
import { isStorageSecret } from '../../io/credentials.js';
import {
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../metadata/json.js';
import { validateSchema } from '../../metadata/schema.js';
import type {
  FormatVersion,
  PartitionSpec,
  Schema,
  SortOrder,
} from '../../metadata/types.js';
import {
  defaultFormatVersion,
  tableCreationVersion,
} from '../../metadata/values.js';
import { validateSortOrderWrite } from '../../metadata/layout.js';
import { validateSpec } from '../../partition/spec.js';
import type {
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  RestServerContext,
} from './types.js';
import type { StorageCredential } from '../rest/types.js';
import type { MetastoreCreateTableOptions } from '../sql/types.js';
import type { Namespace, TableIdentifier } from '../types.js';
import { createIdempotencyContext } from './rest-idempotency-config.js';
import { endpointList } from './rest-endpoints.js';

const defaultMaxRequestBytes = 16 * 1024 * 1024;
const maxPageSize = 10_000;

interface HttpFailure {
  status: number;
  type: string;
}

const errorResponses: Partial<Record<IcebergErrorCode, HttpFailure>> = {
  ACCESS_DENIED: { status: 403, type: 'NotAuthorizedException' },
  AUTHENTICATION_FAILED: { status: 401, type: 'NotAuthorizedException' },
  CATALOG_ALREADY_EXISTS: { status: 409, type: 'AlreadyExistsException' },
  COMMIT_BASE_REPLACED: { status: 409, type: 'CommitFailedException' },
  COMMIT_CONFLICT: { status: 409, type: 'CommitFailedException' },
  DATA_SIZE_LIMIT: { status: 413, type: 'RequestEntityTooLargeException' },
  INVALID_ARGUMENT: { status: 400, type: 'BadRequestException' },
  INVALID_METADATA: { status: 400, type: 'BadRequestException' },
  INVALID_OPERATION: { status: 400, type: 'BadRequestException' },
  IDEMPOTENCY_KEY_REUSED: { status: 400, type: 'IdempotencyKeyReused' },
  NAMESPACE_NOT_EMPTY: { status: 409, type: 'NamespaceNotEmptyException' },
  SERVICE_UNAVAILABLE: { status: 503, type: 'ServiceUnavailableException' },
  THROTTLED: { status: 429, type: 'TooManyRequestsException' },
  TIMEOUT: { status: 504, type: 'GatewayTimeoutException' },
  UNSUPPORTED_FEATURE: { status: 501, type: 'UnsupportedOperationException' },
};

export function record(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new IcebergError('INVALID_ARGUMENT', `Expected ${label} object`);
  }
  return value as Record<string, unknown>;
}

export function string(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value) {
    throw new IcebergError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  return value;
}

export function stringMap(
  value: unknown,
  label: string,
): Record<string, string> {
  const source = record(value, label);
  const result = Object.create(null) as Record<string, string>;
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry !== 'string') {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Expected string value for ${label} ${key}`,
      );
    }
    result[key] = entry;
  }
  return result;
}

export function namespace(value: unknown, separator: string): Namespace {
  if (
    !Array.isArray(value) ||
    value.length === 0 ||
    value.some((part) =>
      typeof part !== 'string' || !part || part.includes(separator),
    )
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Expected a non-empty namespace',
    );
  }
  return value as string[];
}

export function identifier(
  value: unknown,
  separator: string,
): TableIdentifier {
  const source = record(value, 'table identifier');
  return {
    namespace: namespace(source.namespace, separator),
    name: string(source.name, 'table name'),
  };
}

export function decodePathPart(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch (cause) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid encoded REST path component', { cause },
    );
  }
}

function normalizedBasePath(value: string | undefined): string {
  const path = (value ?? '/v1').replace(/^\/+|\/+$/g, '');
  if (
    !path ||
    path.split('/').some((part) =>
      !part || part === '.' || part === '..',
    )
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid REST base path');
  }
  return '/' + path;
}

function configuredFormatVersion(
  options: IcebergRestServerOptions,
): FormatVersion {
  return options.defaultFormatVersion ??
    tableCreationVersion(
      undefined,
      options.properties?.['table-default.format-version'],
    ) ??
    defaultFormatVersion;
}

export function createRestServerContext(
  catalog: IcebergRestServerCatalog,
  options: IcebergRestServerOptions,
): RestServerContext {
  const basePath = normalizedBasePath(options.basePath);
  const prefix = (
    options.prefix ?? options.properties?.prefix ?? ''
  ).replace(/^\/+|\/+$/g, '');
  const prefixSegments = prefix ? prefix.split('/') : [];
  if (prefixSegments.some((part) => !part || part === '.' || part === '..')) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid REST catalog prefix');
  }
  const separator = options.namespaceSeparator ?? '\x1f';
  if (Array.from(separator).length !== 1 || separator === '/') {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Namespace separator must be one non-slash character',
    );
  }
  const configuredPageSize = options.properties?.['rest-page-size'];
  const pageSize = options.pageSize ?? (
    configuredPageSize === undefined ? 100 : Number(configuredPageSize)
  );
  if (
    !Number.isSafeInteger(pageSize) ||
    pageSize < 1 ||
    pageSize > maxPageSize
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid default page size');
  }
  const maxRequestBytes = options.maxRequestBytes ?? defaultMaxRequestBytes;
  if (!Number.isSafeInteger(maxRequestBytes) || maxRequestBytes < 1) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid request size limit');
  }
  const idempotency = createIdempotencyContext(
    catalog.warehouse,
    options.idempotency,
  );
  const prefixPath = prefixSegments.length
    ? '/' + prefixSegments.map(encodeURIComponent).join('/')
    : '';
  const routeRoot = basePath + prefixPath;
  const sensitiveProperty =
    /(?:secret|token|password|credential|private[._-]?key|access[._-]?key)/iu;
  const defaults = Object.fromEntries(
    Object.entries(options.properties ?? {}).filter(([key]) =>
      !isStorageSecret(key) && !sensitiveProperty.test(key),
    ),
  );
  if (prefix) {
    defaults.prefix = prefix;
  } else {
    delete defaults.prefix;
  }
  defaults['namespace-separator'] = encodeURIComponent(separator);
  if (
    options.defaultFormatVersion !== undefined ||
    defaults['table-default.format-version'] === undefined
  ) {
    defaults['table-default.format-version'] =
      String(configuredFormatVersion(options));
  }
  defaults['rest-page-size'] = String(pageSize);
  enableRemoteSigningDefault(
    defaults,
    options.signStorageRequest !== undefined,
  );
  return {
    catalog,
    options,
    basePath,
    prefixSegments,
    separator,
    pageSize,
    maxRequestBytes,
    defaults,
    advertised: endpointList(
      routeRoot,
      options.signStorageRequest !== undefined,
    ),
    ...(idempotency && { idempotency }),
  };
}

function enableRemoteSigningDefault(
  defaults: Record<string, string>,
  enabled: boolean,
): void {
  if (enabled && defaults['s3.remote-signing-enabled'] === undefined) {
    defaults['s3.remote-signing-enabled'] = 'true';
  }
}

export function parseRequestPath(
  context: RestServerContext,
  request: Request,
): { url: URL; method: string; parts: string[] } {
  const url = new URL(request.url);
  const rawPath = url.pathname;
  const basePath = context.basePath;
  if (rawPath !== basePath && !rawPath.startsWith(basePath + '/')) {
    throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  const afterBase = rawPath.slice(basePath.length).replace(
    /^\/+|\/+$/g,
    '',
  );
  const pathParts = afterBase
    ? afterBase.split('/').map(decodePathPart)
    : [];
  const method = request.method.toUpperCase();
  const configRoute =
    pathParts.length === 1 && pathParts[0] === 'config' && method === 'GET';
  if (
    !configRoute &&
    context.prefixSegments.some((part, index) => pathParts[index] !== part)
  ) {
    throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  return {
    url,
    method,
    parts: configRoute
      ? pathParts
      : pathParts.slice(context.prefixSegments.length),
  };
}

export function page<T>(
  values: readonly T[],
  url: URL,
  defaultSize: number,
): { values: readonly T[]; nextPageToken?: string } {
  const token = url.searchParams.get('pageToken') ?? '0';
  if (!/^\d+$/.test(token)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid page token');
  }
  const offset = Number(token);
  if (!Number.isSafeInteger(offset) || offset > values.length) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid page token');
  }
  const rawSize = url.searchParams.get('pageSize');
  const size = rawSize === null ? defaultSize : Number(rawSize);
  if (!Number.isSafeInteger(size) || size < 1 || size > maxPageSize) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid page size');
  }
  const end = Math.min(offset + size, values.length);
  return {
    values: values.slice(offset, end),
    ...(end < values.length && { nextPageToken: String(end) }),
  };
}

export async function readJson(
  request: Request,
  maxBytes: number,
): Promise<Record<string, unknown>> {
  if (!request.body) {
    throw new IcebergError('INVALID_ARGUMENT', 'Missing JSON request body');
  }
  const reader = request.body.getReader();
  const decoder = new TextDecoder();
  let bytes = 0;
  let source = '';
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        source += decoder.decode();
        break;
      }
      bytes += value.byteLength;
      if (bytes > maxBytes) {
        await reader.cancel();
        throw new IcebergError(
          'DATA_SIZE_LIMIT', 'REST request body exceeds the configured limit',
        );
      }
      source += decoder.decode(value, { stream: true });
    }
  } finally {
    reader.releaseLock();
  }
  try {
    return record(parseIcebergJson(source), 'request body');
  } catch (cause) {
    if (getIcebergErrorCode(cause)) {
      throw cause;
    }
    throw new IcebergError('INVALID_ARGUMENT', 'Malformed JSON request body', {
      cause,
    });
  }
}

export function locationString(location: string | URL): string {
  return location instanceof URL ? location.href : location;
}

export function tableResponse(
  metadata: import('../../metadata/types.js').TableMetadata,
  metadataLocation?: string | URL,
  storageCredentials: readonly StorageCredential[] = [],
) {
  return {
    metadata,
    ...(metadataLocation !== undefined && {
      'metadata-location': locationString(metadataLocation),
    }),
    config: {},
    'storage-credentials': storageCredentials,
  };
}

function statusFor(error: unknown, action: string): HttpFailure {
  const code = getIcebergErrorCode(error);
  if (code === 'CATALOG_NOT_FOUND') {
    if (action === 'catalog.read') {
      return { status: 404, type: 'NotFoundException' };
    }
    if (error instanceof Error && /namespace/iu.test(error.message)) {
      return { status: 404, type: 'NoSuchNamespaceException' };
    }
    if (action.includes('table')) {
      return { status: 404, type: 'NoSuchTableException' };
    }
    if (action.includes('view')) {
      return { status: 404, type: 'NoSuchViewException' };
    }
    if (action.includes('function')) {
      return { status: 404, type: 'NoSuchFunctionException' };
    }
    return { status: 404, type: 'NoSuchNamespaceException' };
  }
  return (code && errorResponses[code]) ?? {
    status: 500,
    type: 'InternalServerErrorException',
  };
}

export function jsonResponse(
  value: unknown,
  status = 200,
  responseHeaders: Readonly<Record<string, string>> = {},
): Response {
  return new Response(stringifyIcebergJson(value), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
      ...responseHeaders,
    },
  });
}

export function errorResponse(error: unknown, action: string): Response {
  const failure = statusFor(error, action);
  const message = errorMessage(error, failure.status);
  return jsonResponse(
    {
      error: {
        message,
        type: failure.type,
        code: failure.status,
      },
    },
    failure.status,
  );
}

function errorMessage(error: unknown, status: number): string {
  if (getIcebergErrorCode(error) !== undefined && error instanceof Error) {
    return error.message;
  }
  if (status === 500) {
    return 'Catalog request failed';
  }
  return error instanceof Error ? error.message : 'Catalog request failed';
}

export function noContent(): Response {
  return new Response(null, {
    status: 204,
    headers: { 'cache-control': 'no-store' },
  });
}

export function createOptions(
  input: Record<string, unknown>,
  context: RestServerContext,
): { schema: Schema; options: MetastoreCreateTableOptions } {
  validateSchema(input.schema);
  const schema = input.schema;
  const properties = input.properties === undefined
    ? undefined
    : stringMap(input.properties, 'table properties');
  const version = tableCreationVersion(
    undefined,
    properties?.['format-version'],
  ) ?? configuredFormatVersion(context.options);
  const partitionSpec = input['partition-spec'] === undefined
    ? undefined
    : parsePartitionSpec(input['partition-spec']);
  if (partitionSpec !== undefined) {
    validateSpec(schema, partitionSpec, version);
  }
  const sortOrder = input['write-order'] === undefined
    ? undefined
    : parseSortOrder(input['write-order']);
  if (sortOrder !== undefined) {
    validateSortOrderWrite(schema, sortOrder, version);
  }
  if (input.location !== undefined && typeof input.location !== 'string') {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected table location');
  }
  return {
    schema,
    options: {
      formatVersion: version,
      ...(partitionSpec && { partitionSpec }),
      ...(sortOrder && { sortOrder }),
      ...(properties && { properties }),
      ...(typeof input.location === 'string' && { location: input.location }),
    },
  };
}

function parsePartitionSpec(value: unknown): PartitionSpec {
  const source = record(value, 'partition spec');
  if (
    !Number.isSafeInteger(source['spec-id']) ||
    !Array.isArray(source.fields)
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid partition spec');
  }
  for (const field of source.fields) {
    record(field, 'partition field');
  }
  return source as unknown as PartitionSpec;
}

function parseSortOrder(value: unknown): SortOrder {
  const source = record(value, 'sort order');
  if (
    !Number.isSafeInteger(source['order-id']) ||
    !Array.isArray(source.fields)
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid sort order');
  }
  for (const field of source.fields) {
    record(field, 'sort field');
  }
  return source as unknown as SortOrder;
}

export function readNamespacePath(value: string, separator: string): Namespace {
  const parts = value.split(separator);
  if (parts.some((part) => !part)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid REST namespace path');
  }
  return parts;
}
