import { catalogError, getIcebergErrorCode } from '../../../errors.js';
import { isStorageSecret } from '../../../../io/locations/credentials.js';
import { stringifyIcebergJson } from '../../../../metadata/json.js';
import { validateSchema } from '../../../../metadata/schema/schema.js';
import type {
  FormatVersion,
  Schema,
} from '../../../../metadata/types.js';
import {
  defaultFormatVersion,
  integer,
  tableCreationVersion,
} from '../../../../metadata/schema/values.js';
import {
  validateSortOrderWrite,
} from '../../../../metadata/partitioning/layout.js';
import { validateSpec } from '../../../../partition/spec.js';
import type {
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  RestActionState,
  RestServerContext,
} from '../../types.js';
import type { MetastoreCreateTableOptions } from '../../../sql/types.js';
import type { Namespace, TableIdentifier } from '../../../types.js';
import { createIdempotencyContext } from './idempotency-config.js';
import { endpointList } from './endpoints.js';
import {
  parsePartitionSpec,
  parseSortOrder,
} from '../commit/layout-parsing.js';
import { createScanPlanConfig } from '../scan/config.js';
import { record } from './json.js';
import { maxPageSize } from './page.js';

export { errorResponse } from '../../../errors.js';
export { readJson, record } from './json.js';
export { page, pageRequest } from './page.js';
export { locationString, tableResponse } from './response-shapes.js';

type AuthorizationResource = Pick<
  import('../../types.js').IcebergRestAuthorizationContext,
  'namespace' | 'identifier'
>;

export async function checkRestAuthorization(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource: AuthorizationResource = {},
): Promise<boolean> {
  actionState.value = action;
  const authorize = context.options.authorize;
  if (!authorize) {
    return context.options.allowUnauthenticated === true;
  }
  try {
    return await authorize({
      request,
      action,
      ...(actionState.principal && { principal: actionState.principal }),
      ...resource,
    }) === true;
  } catch (error) {
    if (getIcebergErrorCode(error) === 'ACCESS_DENIED') {
      return false;
    }
    throw error;
  }
}

export async function authorizeRestRequest(
  context: RestServerContext,
  request: Request,
  actionState: { value: string },
  action: string,
  resource: AuthorizationResource = {},
): Promise<void> {
  if (!await checkRestAuthorization(
    context, request, actionState, action, resource,
  )) {
    throw catalogError('ACCESS_DENIED', 'Catalog access denied');
  }
}

const defaultMaxRequestBytes = 16 * 1024 * 1024;

export function string(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value) {
    throw catalogError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  return value;
}

export function stringArray(value: unknown, label: string): string[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  const values: unknown[] = value;
  const result: string[] = [];
  for (const part of values) {
    if (typeof part !== 'string') {
      throw catalogError('INVALID_ARGUMENT', `Expected ${label}`);
    }
    result.push(part);
  }
  return result;
}

export function integerArray(value: unknown, label: string): number[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  const values: unknown[] = value;
  return values.map((part) => integer(part, label));
}

export function stringMap(
  value: unknown,
  label: string,
): Record<string, string> {
  const source = record(value, label);
  const entries: [string, string][] = [];
  for (const key of Object.keys(source)) {
    const entry = Reflect.get(source, key);
    if (typeof entry !== 'string') {
      throw catalogError(
        'INVALID_ARGUMENT', `Expected string value for ${label} ${key}`,
      );
    }
    entries.push([key, entry]);
  }
  return Object.fromEntries(entries);
}

export function namespace(value: unknown, separator: string): Namespace {
  const parts = stringArray(value, 'namespace');
  if (
    parts.length === 0 ||
    parts.some((part) => !part || part.includes(separator))
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Expected a non-empty namespace',
    );
  }
  return parts;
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
    return decodeURIComponent(value.replaceAll('+', '%20'));
  } catch (cause) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid encoded REST path component', { cause },
    );
  }
}

export function normalizedBasePath(value: string | undefined): string {
  const path = (value ?? '/v1').replace(/^\/+|\/+$/g, '');
  if (
    !path ||
    path.split('/').some((part) =>
      !part || part === '.' || part === '..',
    )
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST base path');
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

function catalogDefaults(
  options: IcebergRestServerOptions,
  prefix: string,
  pageSize: number,
  separator: string,
  startSnapshotInclusive: string,
): Record<string, string> {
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
  defaults['rest-scan-planning.start-snapshot-inclusive'] =
    startSnapshotInclusive;
  enableRemoteSigningDefault(
    defaults,
    options.signStorageRequest !== undefined,
  );
  return defaults;
}

function validateListingAuthorizationSetting(
  options: IcebergRestServerOptions,
): void {
  if (
    options.authorize !== undefined &&
    typeof options.authorize !== 'function'
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid authorization callback');
  }
  if (
    options.allowUnauthenticated !== undefined &&
    typeof options.allowUnauthenticated !== 'boolean'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid unauthenticated access setting',
    );
  }
  if (
    options.filterUnauthorizedListings !== undefined &&
    typeof options.filterUnauthorizedListings !== 'boolean'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid listing authorization setting',
    );
  }
}

function configuredPrefixSegments(
  options: IcebergRestServerOptions,
): { prefix: string; prefixSegments: string[] } {
  const prefix = (
    options.prefix ?? options.properties?.prefix ?? ''
  ).replace(/^\/+|\/+$/g, '');
  const prefixSegments = prefix ? prefix.split('/') : [];
  if (prefixSegments.some((part) => !part || part === '.' || part === '..')) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST catalog prefix');
  }
  return { prefix, prefixSegments };
}

function configuredNamespaceSeparator(
  options: IcebergRestServerOptions,
): string {
  const separator = options.namespaceSeparator ?? '\x1f';
  if (Array.from(separator).length !== 1 || separator === '/') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Namespace separator must be one non-slash character',
    );
  }
  return separator;
}

function configuredPageSize(
  options: IcebergRestServerOptions,
): number {
  const configuredPageSize = options.properties?.['rest-page-size'];
  const pageSize = options.pageSize ?? (
    configuredPageSize === undefined ? 100 : Number(configuredPageSize)
  );
  if (
    !Number.isSafeInteger(pageSize) ||
    pageSize < 1 ||
    pageSize > maxPageSize
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid default page size');
  }
  return pageSize;
}

function validateRequestSizeLimit(
  options: IcebergRestServerOptions,
): number {
  const maxRequestBytes = options.maxRequestBytes ?? defaultMaxRequestBytes;
  if (!Number.isSafeInteger(maxRequestBytes) || maxRequestBytes < 1) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid request size limit');
  }
  return maxRequestBytes;
}

function validateSoftDeleteSetting(
  options: IcebergRestServerOptions,
): void {
  if (
    options.softDelete !== undefined &&
    (!options.softDelete || typeof options.softDelete !== 'object' ||
      !Number.isSafeInteger(options.softDelete.retentionMs) ||
      options.softDelete.retentionMs < 1)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid soft-delete retention period',
    );
  }
}

function validatePrincipalResolverSetting(
  options: IcebergRestServerOptions,
): void {
  if (
    options.resolvePrincipal !== undefined &&
    typeof options.resolvePrincipal !== 'function'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid authorization principal resolver',
    );
  }
}

export function createRestServerContext(
  catalog: IcebergRestServerCatalog,
  options: IcebergRestServerOptions,
): RestServerContext {
  const basePath = normalizedBasePath(options.basePath);
  const { prefix, prefixSegments } = configuredPrefixSegments(options);
  const separator = configuredNamespaceSeparator(options);
  const pageSize = configuredPageSize(options);
  const maxRequestBytes = validateRequestSizeLimit(options);
  validateSoftDeleteSetting(options);
  validateListingAuthorizationSetting(options);
  validatePrincipalResolverSetting(options);
  const scanPlan = createScanPlanConfig(options);
  const idempotency = createIdempotencyContext(
    catalog.warehouse,
    options.idempotency,
  );
  const prefixPath = prefixSegments.length
    ? '/' + prefixSegments.map(encodeURIComponent).join('/')
    : '';
  const routeRoot = basePath + prefixPath;
  const defaults = catalogDefaults(
    options,
    prefix,
    pageSize,
    separator,
    scanPlan.startSnapshotInclusive,
  );
  return {
    catalog,
    options,
    basePath,
    prefixSegments,
    separator,
    pageSize,
    maxRequestBytes,
    scanPlanBatchSize: scanPlan.batchSize,
    scanPlanLifetimeMs: scanPlan.lifetimeMs,
    defaults,
    overrides: { warehouse: catalog.warehouse },
    advertised: endpointList(
      routeRoot,
      options.signStorageRequest !== undefined,
      options.scanPlanStore !== undefined,
      options.reportMetrics !== undefined,
      options.issueOAuthToken !== undefined,
      basePath,
      options.executeSql !== undefined &&
        (options.loadTableEnrichment === undefined ||
          options.executeSqlEnforcesReadRestrictions === true),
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
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
  const oauthTokenRoute =
    pathParts.length === 2 && pathParts[0] === 'oauth' &&
    pathParts[1] === 'tokens';
  const sqlRoute =
    pathParts.length === 1 && pathParts[0] === 'sql' && method === 'POST';
  if (
    !configRoute && !oauthTokenRoute && !sqlRoute &&
    context.prefixSegments.some((part, index) => pathParts[index] !== part)
  ) {
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  return {
    url,
    method,
    parts: configRoute || oauthTokenRoute || sqlRoute
      ? pathParts
      : pathParts.slice(context.prefixSegments.length),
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

export function simpleJsonResponse(
  value: unknown,
  status = 200,
  responseHeaders: Readonly<Record<string, string>> = {},
): Response {
  const body = JSON.stringify(value);
  if (body === undefined) {
    throw new TypeError('Expected a JSON response value');
  }
  return new Response(body, {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
      ...responseHeaders,
    },
  });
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
    throw catalogError('INVALID_ARGUMENT', 'Expected table location');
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

export function readNamespacePath(value: string, separator: string): Namespace {
  const parts = value.split(separator);
  if (parts.some((part) => !part)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid REST namespace path');
  }
  return parts;
}
