import { createHash } from 'node:crypto';
import { catalogError, hasErrorCode } from '../errors.js';
import { stringifyIcebergJson } from '../../metadata/json.js';
import type { DeepReadonly, TableMetadata } from '../../metadata/types.js';
import type { TableIdentifier } from '../types.js';
import type { StorageCredential } from '../rest/types.js';
import type {
  IcebergRestTableEnrichment,
  IcebergRestStorageAccess,
  RestActionState,
  RestServerContext,
} from './types.js';
import { authorizeStorageAccess } from './rest-storage-access.js';
import {
  jsonResponse,
  locationString,
  tableResponse,
} from './rest-protocol.js';

function compareString(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

function tableEtag(
  metadataLocation: string | URL,
  url: URL,
  enrichment: string,
): string {
  const params = [...url.searchParams];
  const value = stringifyIcebergJson([
    locationString(metadataLocation),
    params,
    enrichment,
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

function matchesIfNoneMatch(header: string | null, etag: string): boolean {
  return header?.split(',').some((value) => {
    const candidate = value.trim();
    return candidate === '*' ||
      (candidate.startsWith('W/') ? candidate.slice(2) : candidate) === etag;
  }) ?? false;
}

export async function tableJsonResponse(
  context: RestServerContext,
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
  const storageCredentials = await loadVendedCredentials(
    context, request, actionState, identifier, metadata, undefined,
    authorizedAccess,
  );
  const value = stringifyIcebergJson(canonicalJson(enrichment));
  const etag = metadataLocation === undefined
    ? undefined
    : tableEtag(metadataLocation, new URL(request.url), value);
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

function withCredentialsRefreshEndpoint(
  context: RestServerContext,
  identifier: TableIdentifier,
  credentials: readonly StorageCredential[],
  enrichment: IcebergRestTableEnrichment,
) {
  const namespacePath = identifier.namespace
    .map(encodeURIComponent)
    .join(encodeURIComponent(context.separator));
  const basePath = context.basePath.replace(/^\/+|\/+$/gu, '');
  const prefixPath = context.prefixSegments.map(encodeURIComponent).join('/');
  const endpoint = [
    basePath,
    prefixPath,
    'namespaces',
    namespacePath,
    'tables',
    encodeURIComponent(identifier.name),
    'credentials',
  ].filter(Boolean).join('/');
  const properties: Record<string, string> = {};
  const advertise = (property: string, applies: boolean) => {
    if (
      applies &&
      context.defaults[property] === undefined &&
      !Object.hasOwn(enrichment.config ?? {}, property)
    ) {
      properties[property] = endpoint;
    }
  };
  advertise('client.refresh-credentials-endpoint', credentials.length > 0);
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

export async function loadVendedCredentials(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  planId?: string,
  authorizedAccess?: IcebergRestStorageAccess,
): Promise<readonly StorageCredential[]> {
  const refreshRequest = credentialRefreshRequest(request);
  const delegation = storageDelegation(request);
  if (!refreshRequest && (!delegation.vended || delegation.none)) {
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
  const credentials = await vendor({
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
    'Storage credential vending did not return table credentials',
  );
}

export async function authorizeVendedCredentialAccess(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
): Promise<IcebergRestStorageAccess | undefined> {
  const refreshRequest = credentialRefreshRequest(request);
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
      'UNSUPPORTED_FEATURE', 'Storage credential vending is not configured',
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

function storageDelegation(request: Request): {
  none: boolean;
  vended: boolean;
  remoteSigning: boolean;
} {
  const mechanisms = request.headers.get('x-iceberg-access-delegation') ?? '';
  const values = mechanisms.split(',').map((value) =>
    value.trim().toLowerCase()
  );
  return {
    none: values.includes('none'),
    vended: values.includes('vended-credentials'),
    remoteSigning: values.includes('remote-signing'),
  };
}

function credentialRefreshRequest(request: Request): boolean {
  return new URL(request.url).pathname.replace(/\/+$/u, '').endsWith(
    '/credentials',
  );
}
