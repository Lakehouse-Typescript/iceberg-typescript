import type {
  IcebergRestAuthorizationPrincipal,
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  IcebergRestTableAccessCatalog,
  RestServerContext,
  RestActionState,
} from '../../types.js';
import { catalogError } from '../../../errors.js';
import {
  createRestServerContext,
  errorResponse,
  parseRequestPath,
  readNamespacePath,
} from './protocol.js';
import { loadTable } from '../table/actions.js';
import { routeTableAccess } from '../table/routes.js';
import { dispatchRestRequest } from './routes.js';
import { prepareIdempotency } from './idempotency.js';
import type { PreparedIdempotencyRequest } from './idempotency.js';

export { createIcebergRestRBACAuthorizer } from '../../authorization.js';
export type { IcebergRestRBACOptions } from '../../authorization.js';
export { createS3StorageRequestSigner } from '../../s3-storage-signer.js';
export type {
  S3SignerSetting,
  S3StorageRequestSignerOptions,
} from '../../s3-storage-signer.js';
export { createS3StorageCredentialVendor } from
  '../../s3-storage-credentials.js';
export type {
  S3StorageCredentialAccess,
  S3StorageCredentialSetting,
  S3StorageCredentialVendor,
  S3StorageCredentialVendorOptions,
} from '../../s3-storage-credentials.js';
export { createGcsStorageCredentialVendor } from
  '../../gcs-storage-credentials.js';
export type {
  GcsStorageCredentialAccess,
  GcsSourceAuthClient,
  GcsStorageCredentialSetting,
  GcsStorageCredentialVendor,
  GcsStorageCredentialVendorOptions,
} from '../../gcs-storage-credentials.js';
export { createAzureStorageCredentialVendor } from
  '../../azure-storage-credentials.js';
export type {
  AzureStorageCredentialAccess,
  AzureStorageTokenCredential,
  AzureStorageCredentialSetting,
  AzureStorageCredentialVendor,
  AzureStorageCredentialVendorOptions,
} from '../../azure-storage-credentials.js';
export { createIcebergRestCedarAuthorizer } from '../../cedar-authorization.js';
export type {
  IcebergRestCedarAttributes,
  IcebergRestCedarAuthorizerOptions,
  IcebergRestCedarSchema,
} from '../../cedar-authorization.js';
export { createIcebergRestOidcPrincipalResolver } from
  '../../oidc-authorization.js';
export type {
  IcebergRestOidcPrincipalResolverOptions,
} from '../../oidc-authorization.js';
export { createIcebergRestWarehouseHandler } from '../../warehouse-handler.js';
export type {
  IcebergRestWarehouseHandlerOptions,
} from '../../warehouse-handler.js';
export { createIcebergRestManagementHandler } from
  '../../management/handler.js';
export type {
  IcebergRestManagementAuthorizationContext,
  IcebergRestManagementHandlerOptions,
} from '../../management/handler.js';

export type {
  IcebergRestAuthorizer,
  IcebergRestAuthorizationAuditEvent,
  IcebergRestAuthorizationAuditPage,
  IcebergRestAuthorizationAuditQuery,
  IcebergRestAuthorizationAuditStore,
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
  IcebergRestAuthorizationGrantChanges,
  IcebergRestAuthorizationGrantPage,
  IcebergRestAuthorizationGrantPageQuery,
  IcebergRestAuthorizationContext,
  IcebergRestAuthorizationCheck,
  IcebergRestAuthorizationPrincipal,
  IcebergRestPrincipalAwareAuthorizer,
  IcebergRestPrincipalResolver,
  IcebergRestAuthorizationStore,
  IcebergRestGrant,
  IcebergRestGrantManagementStore,
  IcebergRestGrantResource,
  IcebergRestGrantSubject,
  IcebergRestIdempotencyStore,
  IcebergRestMetricsContext,
  IcebergRestOAuthTokenFailure,
  IcebergRestOAuthTokenContext,
  IcebergRestOAuthTokenGrant,
  IcebergRestErrorContext,
  IcebergRestPage,
  IcebergRestPageRequest,
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  IcebergRestScanPlanStore,
  IcebergRestTableAccessCatalog,
  IcebergRestTableAccessTable,
  IcebergRestStorageSignContext,
  IcebergRestStorageAccess,
  IcebergRestStorageCredentialContext,
  IcebergRestTableEnrichment,
  IcebergRestTableResponseContext,
} from '../../types.js';
export type {
  CatalogTabularType,
  DeletedCatalogTabular,
  DeletedCatalogTabularPage,
  DeletedCatalogTabularPurgeResult,
} from '../../../types.js';
export type {
  CatalogTask,
  CatalogTaskPage,
  CatalogTaskPageOptions,
  CatalogTaskQueueStats,
  CatalogTaskStatus,
  CatalogTaskTypeStats,
  EnqueueCatalogTask,
} from '../../../sql/tasks/index.js';
export type {
  CatalogApplicableMaintenancePolicy,
  CatalogMaintenancePolicy,
  CatalogMaintenancePolicyContent,
  CatalogMaintenancePolicyPage,
  CatalogMaintenancePolicyPageOptions,
  CatalogMaintenancePolicyScope,
  CatalogMaintenancePolicyStore,
  CatalogMaintenancePolicyType,
} from '../../../sql/maintenance/policies.js';
export type {
  CatalogChangeEvent,
  CatalogChangeEventPage,
  CatalogChangeEventPageOptions,
  CatalogChangeEventStore,
  CatalogChangeEventType,
} from '../../../sql/events/events.js';

export function createIcebergRestHandler(
  catalog: IcebergRestServerCatalog,
  options: IcebergRestServerOptions = {},
): (request: Request) => Promise<Response> {
  return serveRestRequests(
    createRestServerContext(catalog, options),
    dispatchRestRequest,
  );
}

/** Serve scan planning and storage access using the catalog's table loader. */
export function createIcebergRestTableAccessHandler(
  catalog: IcebergRestTableAccessCatalog,
  options: IcebergRestServerOptions,
): (request: Request) => Promise<Response> {
  return serveRestRequests(
    createRestServerContext(catalog, options),
    async (context, request, url, method, parts, actionState) => {
      if (parts[0] === 'namespaces' && parts[1] &&
        parts[2] === 'tables' && parts[3]) {
        const identifier = {
          namespace: readNamespacePath(parts[1], context.separator),
          name: parts[3],
        };
        if (parts.length === 4 && method === 'GET') {
          return await loadTable(context, request, identifier, actionState);
        }
        const response = routeTableAccess(
          context, request, url, method, identifier, parts, actionState,
        );
        if (response) {
          return await response;
        }
      }
      throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
    },
  );
}

function serveRestRequests<Catalog extends IcebergRestTableAccessCatalog>(
  context: RestServerContext<Catalog>,
  dispatch: (
    context: RestServerContext<Catalog>,
    request: Request,
    url: URL,
    method: string,
    parts: string[],
    actionState: RestActionState,
  ) => Promise<Response>,
): (request: Request) => Promise<Response> {
  return async (request) => {
    const actionState: RestActionState = { value: 'catalog.read' };
    try {
      const route = parseRequestPath(context, request);
      const tokenEndpoint = route.parts.length === 2 &&
        route.parts[0] === 'oauth' && route.parts[1] === 'tokens' &&
        route.method === 'POST';
      const authentication = authenticateRestRequest(
        request, tokenEndpoint, context.options, actionState,
      );
      if (authentication) {
        await authentication;
      }
      let prepared: PreparedIdempotencyRequest;
      if (tokenEndpoint) {
        prepared = { request };
      } else {
        const preparation = prepareIdempotency(
          context,
          request,
          actionState.principal?.id ?? 'anonymous',
        );
        prepared = preparation instanceof Promise
          ? await preparation
          : preparation;
      }
      if (prepared.idempotency) {
        actionState.idempotency = prepared.idempotency;
      }
      return await dispatch(
        context,
        prepared.request,
        route.url,
        route.method,
        route.parts,
        actionState,
      );
    } catch (error) {
      try {
        await context.options.onError?.(error, {
          request,
          action: actionState.value,
        });
      } catch {
        // Error reporting does not replace the request's Iceberg response.
      }
      return errorResponse(error, actionState.value);
    }
  };
}

function authenticateRestRequest(
  request: Request,
  tokenEndpoint: boolean,
  options: IcebergRestServerOptions,
  actionState: RestActionState,
): void | Promise<void> {
  if (tokenEndpoint) {
    return;
  }
  if (!options.authorize && !options.allowUnauthenticated) {
    throw catalogError('ACCESS_DENIED', 'Catalog access denied');
  }
  const resolver = options.resolvePrincipal ??
    options.authorize?.resolvePrincipal;
  if (!resolver) {
    actionState.principal = { id: 'anonymous' };
    return;
  }
  return Promise.resolve(resolver(request)).then((principal) => {
    if (principal !== undefined) {
      actionState.principal = resolvedPrincipal(principal);
      return;
    }
    if (options.allowUnauthenticated && !options.authorize) {
      actionState.principal = { id: 'anonymous' };
      return;
    }
    throw catalogError(
      'AUTHENTICATION_FAILED', 'A catalog principal is required',
    );
  });
}

function resolvedPrincipal(
  value: IcebergRestAuthorizationPrincipal,
): IcebergRestAuthorizationPrincipal {
  if (
    !value || typeof value !== 'object' ||
    typeof value.id !== 'string' || !value.id.trim()
  ) {
    throw catalogError(
      'AUTHENTICATION_FAILED', 'Invalid catalog principal',
    );
  }
  const roles = resolvedPrincipalRoles(value.roles);
  return {
    id: value.id,
    ...(roles !== undefined && { roles }),
  };
}

function resolvedPrincipalRoles(value: unknown): string[] | undefined {
  if (value === undefined) {
    return;
  }
  if (!Array.isArray(value) || value.length > 256) {
    throw catalogError(
      'AUTHENTICATION_FAILED', 'Invalid catalog principal',
    );
  }
  const values: unknown[] = value;
  const roles: string[] = [];
  for (const role of values) {
    if (typeof role !== 'string' || !role.trim()) {
      throw catalogError(
        'AUTHENTICATION_FAILED', 'Invalid catalog principal',
      );
    }
    roles.push(role);
  }
  return roles;
}
