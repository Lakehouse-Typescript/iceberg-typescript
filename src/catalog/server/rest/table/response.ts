import { createHash } from 'node:crypto';
import { catalogError, hasErrorCode } from '../../../errors.js';
import { stringifyIcebergJson } from '../../../../metadata/json.js';
import type {
  DeepReadonly, TableMetadata,
} from '../../../../metadata/types.js';
import {
  parseStorageCredentials,
} from '../../../../io/locations/credentials.js';
import type { TableIdentifier } from '../../../types.js';
import type { StorageCredential } from '../../../rest/types.js';
import {
  emptyReadRestrictions,
} from '../../../rest/catalog/restriction-shape.js';
import type {
  IcebergRestTableEnrichment,
  IcebergRestStorageAccess,
  IcebergRestStorageCredentialContext,
  RestActionState,
  RestTableAccessContext,
} from '../../types.js';
import { isCredentialRefreshRequest } from '../../storage-credentials.js';
import { authorizeStorageAccess } from '../storage/access.js';
import {
  jsonResponse,
  locationString,
  tableResponse,
} from '../transport/protocol.js';

function compareString(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

export function tableEtag(
  metadataLocation: string | URL,
  url: URL,
  enrichment: IcebergRestTableEnrichment,
): string {
  const params = [...url.searchParams].sort((left, right) => {
    const keyOrder = compareString(left[0], right[0]);
    return keyOrder === 0 ? compareString(left[1], right[1]) : keyOrder;
  });
  const value = stringifyIcebergJson([
    locationString(metadataLocation),
    params,
    stringifyIcebergJson(canonicalJson(enrichment)),
  ]);
  return `"${createHash('sha256').update(value).digest('base64url')}"`;
}

function canonicalJson(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalJson);
  }
  if (typeof value !== 'object' || value === null) {
    return value;
  }
  return Object.fromEntries(
    Object.keys(value)
      .sort(compareString)
      .map((key) => [key, canonicalJson(Reflect.get(value, key))]),
  );
}

export function matchesIfNoneMatch(
  header: string | null | undefined,
  etag: string,
): boolean {
  if (header === null || header === undefined) {
    return false;
  }
  let start = 0;
  let quoted = false;
  for (let index = 0; index <= header.length; index += 1) {
    if (index < header.length && header[index] === '"') {
      quoted = !quoted;
    }
    if (index === header.length || (header[index] === ',' && !quoted)) {
      const candidate = header.slice(start, index).trim();
      const comparable = candidate.startsWith('W/')
        ? candidate.slice(2).trim()
        : candidate;
      if (candidate === '*' || comparable === etag) {
        return true;
      }
      start = index + 1;
    }
  }
  return false;
}

export async function tableJsonResponse(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation?: string | URL,
  authorizedAccess?: IcebergRestStorageAccess,
): Promise<Response> {
  const enrichment = await context.options.loadTableEnrichment?.({
    request,
    identifier,
    metadata,
    ...(metadataLocation !== undefined && { metadataLocation }),
  }) ?? {};
  const restrictedRead = !emptyReadRestrictions(enrichment.readRestrictions);
  const storageCredentials = restrictedRead
    ? []
    : await loadVendedCredentials(
      context, request, actionState, identifier, metadata, undefined,
      authorizedAccess, enrichment.readRestrictions,
    );
  const etag = metadataLocation === undefined
    ? undefined
    : tableEtag(metadataLocation, new URL(request.url), enrichment);
  if (etag && storageCredentials.length === 0 && request.method === 'GET') {
    if (matchesIfNoneMatch(request.headers.get('if-none-match'), etag)) {
      return new Response(null, {
        status: 304,
        headers: { etag, 'cache-control': 'no-store' },
      });
    }
  }
  const responseEnrichment = withCredentialsRefreshEndpoint(
    context,
    identifier,
    storageCredentials,
    enrichment,
  );
  const responseBody = tableResponse(
    metadata, metadataLocation, storageCredentials, responseEnrichment,
  );
  return jsonResponse(
    responseBody,
    200,
    etag ? { etag } : {},
  );
}

export function storageCredentialRefreshEndpoint(
  identifier: TableIdentifier,
  options: {
    basePath?: string;
    prefix?: string;
    prefixSegments?: readonly string[];
    namespaceSeparator?: string;
  } = {},
): string {
  const basePath = (options.basePath ?? '/v1').replace(/^\/+|\/+$/gu, '');
  const prefix = (options.prefix ?? '').replace(/^\/+|\/+$/gu, '');
  const baseSegments = basePath.split('/');
  const prefixSegments = options.prefixSegments ?? (prefix ? [prefix] : []);
  const separator = options.namespaceSeparator ?? '\x1f';
  if (
    !basePath ||
    [...baseSegments, ...prefixSegments].some((part) =>
      !part || part === '.' || part === '..'
    ) ||
    Array.from(separator).length !== 1 || separator === '/'
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid credential endpoint path');
  }
  const namespacePath = identifier.namespace
    .map(encodeURIComponent)
    .join(encodeURIComponent(separator));
  return '/' + [
    basePath,
    ...prefixSegments.map(encodeURIComponent),
    'namespaces',
    namespacePath,
    'tables',
    encodeURIComponent(identifier.name),
    'credentials',
  ].join('/');
}

export interface StorageDelegationMechanisms {
  readonly none: boolean;
  readonly vended: boolean;
  readonly remoteSigning: boolean;
}

export function parseStorageDelegationHeader(
  header: string | readonly string[] | null | undefined,
): StorageDelegationMechanisms {
  const value = typeof header === 'string' ? header : header?.join(',') ?? '';
  const mechanisms = value.split(',').map((mechanism) =>
    mechanism.trim().toLowerCase()
  );
  return {
    none: mechanisms.includes('none'),
    vended: mechanisms.includes('vended-credentials'),
    remoteSigning: mechanisms.includes('remote-signing'),
  };
}

export function withStorageCredentialRefreshEndpoint(
  enrichment: IcebergRestTableEnrichment,
  credentials: readonly StorageCredential[],
  endpoint: string,
  defaults: Readonly<Record<string, string>> = {},
  advertiseWithoutCredentials = false,
): IcebergRestTableEnrichment {
  const properties: Record<string, string> = {};
  const advertise = (property: string, applies: boolean) => {
    if (
      applies &&
      defaults[property] === undefined &&
      !Object.hasOwn(enrichment.config ?? {}, property)
    ) {
      properties[property] = endpoint;
    }
  };
  advertise(
    'client.refresh-credentials-endpoint',
    credentials.length > 0 || advertiseWithoutCredentials,
  );
  advertise(
    's3.client.refresh-credentials-endpoint',
    credentials.some((credential) =>
      credential.config['s3.session-token'] !== undefined
    ),
  );
  advertise(
    'gcs.oauth2.refresh-credentials-endpoint',
    credentials.some((credential) =>
      credential.config['gcs.oauth2.token'] !== undefined
    ),
  );
  advertise(
    'adls.refresh-credentials-endpoint',
    credentials.some((credential) =>
      Object.keys(credential.config).some((key) =>
        key.startsWith('adls.sas-token.')
      )
    ),
  );
  if (Object.keys(properties).length === 0) {
    return enrichment;
  }
  return {
    ...enrichment,
    config: {
      ...enrichment.config,
      ...properties,
    },
  };
}

export async function loadTableStorageCredentials(
  vendor: ((
    context: IcebergRestStorageCredentialContext,
  ) => Promise<readonly StorageCredential[]>) | undefined,
  context: IcebergRestStorageCredentialContext,
): Promise<readonly StorageCredential[]> {
  if (!vendor) {
    return [];
  }
  return parseStorageCredentials(await vendor(context));
}

function credentialsRefreshEndpoint(
  context: RestTableAccessContext,
  identifier: TableIdentifier,
): string {
  return storageCredentialRefreshEndpoint(identifier, {
    basePath: context.basePath,
    prefixSegments: context.prefixSegments,
    namespaceSeparator: context.separator,
  });
}

function withCredentialsRefreshEndpoint(
  context: RestTableAccessContext,
  identifier: TableIdentifier,
  credentials: readonly StorageCredential[],
  enrichment: IcebergRestTableEnrichment,
): IcebergRestTableEnrichment {
  return withStorageCredentialRefreshEndpoint(
    enrichment,
    credentials,
    credentialsRefreshEndpoint(context, identifier),
    context.defaults,
  );
}

export async function loadVendedCredentials(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  planId: string | undefined,
  authorizedAccess: IcebergRestStorageAccess | undefined,
  readRestrictions: unknown,
): Promise<readonly StorageCredential[]> {
  const refreshRequest = isCredentialRefreshRequest(request);
  const delegation = storageDelegation(request);
  if (!refreshRequest && (!delegation.vended || delegation.none)) {
    return [];
  }
  if (!emptyReadRestrictions(readRestrictions)) {
    return [];
  }

  const remoteSigningFallback =
    !refreshRequest && delegation.remoteSigning &&
    context.options.signStorageRequest !== undefined;
  const vendor = context.options.loadStorageCredentials;
  const access = authorizedAccess ?? await authorizeVendedCredentialAccess(
    context, request, actionState, identifier,
  );
  if (!vendor || access === undefined) {
    return [];
  }
  const credentials = await loadTableStorageCredentials(vendor, {
    request,
    identifier,
    metadata,
    access,
    ...(planId !== undefined && { planId }),
  });
  if (credentials.length > 0 || remoteSigningFallback) {
    return credentials;
  }
  throw catalogError(
    'UNSUPPORTED_FEATURE',
    'The storage credential vendor returned no credentials for this table. ' +
      'Check the vendor scope and storage location, ' +
      'or enable remote signing for S3.',
  );
}

export async function loadTableReadRestrictions(
  context: RestTableAccessContext,
  request: Request,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
): Promise<unknown> {
  const enrichment = await context.options.loadTableEnrichment?.({
    request,
    identifier,
    metadata,
  });
  return enrichment?.readRestrictions;
}

export function assertNoRestrictedReadStorageAccess(
  readRestrictions: unknown,
): void {
  if (!emptyReadRestrictions(readRestrictions)) {
    throw catalogError(
      'ACCESS_DENIED',
      'Direct storage access is disabled for tables with read restrictions',
    );
  }
}

export async function authorizeVendedCredentialAccess(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
): Promise<IcebergRestStorageAccess | undefined> {
  const refreshRequest = isCredentialRefreshRequest(request);
  const delegation = storageDelegation(request);
  if (!refreshRequest && (!delegation.vended || delegation.none)) {
    return;
  }
  const remoteSigningFallback =
    !refreshRequest && delegation.remoteSigning &&
    context.options.signStorageRequest !== undefined;
  if (!context.options.loadStorageCredentials) {
    if (remoteSigningFallback) {
      return;
    }
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'Storage credential vending is not configured. ' +
        'Configure loadStorageCredentials on the catalog, ' +
        'or use a supported storage access method.',
    );
  }
  const previousAction = actionState.value;
  try {
    const access = await authorizeStorageAccess(
      context, request, actionState, identifier,
    );
    actionState.value = previousAction;
    return access;
  } catch (error) {
    if (remoteSigningFallback && hasErrorCode(error, 'ACCESS_DENIED')) {
      actionState.value = previousAction;
      return;
    }
    throw error;
  }
}

function storageDelegation(
  request: Request,
): StorageDelegationMechanisms {
  return parseStorageDelegationHeader(
    request.headers.get('x-iceberg-access-delegation'),
  );
}
