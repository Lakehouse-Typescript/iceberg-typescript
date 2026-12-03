import { randomUUID } from 'node:crypto';
import { catalogError } from '../../errors.js';
import { authorizationResourceKey } from '../authorization.js';
import type {
  IcebergRestGrant,
  IcebergRestGrantResource,
} from '../types.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './types.js';

const managementAuditCatalogId = 'management';

export async function authorizeManagement(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  action: ManagementAction,
  projectId?: string,
  warehouseId?: string,
  catalogId?: string,
  principalId?: string,
  resource?: IcebergRestGrantResource,
  grants?: readonly IcebergRestGrant[],
  roleId?: string,
  identityRoleId?: string,
): Promise<void> {
  if (!(await isManagementAuthorized(
    options,
    request,
    action,
    projectId,
    warehouseId,
    catalogId,
    principalId,
    resource,
    grants,
    roleId,
    identityRoleId,
  ))) {
    throw catalogError('ACCESS_DENIED', 'Management access denied');
  }
}

export async function isManagementAuthorized(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  action: ManagementAction,
  projectId?: string,
  warehouseId?: string,
  catalogId?: string,
  principalId?: string,
  resource?: IcebergRestGrantResource,
  grants?: readonly IcebergRestGrant[],
  roleId?: string,
  identityRoleId?: string,
): Promise<boolean> {
  let allowed: boolean;
  try {
    allowed = (await options.authorize({
      request,
      action,
      ...(projectId !== undefined && { projectId }),
      ...(warehouseId !== undefined && { warehouseId }),
      ...(catalogId !== undefined && { catalogId }),
      ...(roleId !== undefined && { roleId }),
      ...(identityRoleId !== undefined && { identityRoleId }),
      ...(principalId !== undefined && { principalId }),
      ...(resource !== undefined && { resource }),
      ...(grants !== undefined && { grants }),
    })) === true;
  } catch (error) {
    await recordManagementAuthorization(
      options,
      request,
      action,
      projectId,
      warehouseId,
      catalogId,
      resource,
      grants,
      'error',
    );
    throw error;
  }
  await recordManagementAuthorization(
    options,
    request,
    action,
    projectId,
    warehouseId,
    catalogId,
    resource,
    grants,
    allowed ? 'allowed' : 'denied',
  );
  return allowed;
}

async function recordManagementAuthorization(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  action: ManagementAction,
  projectId: string | undefined,
  warehouseId: string | undefined,
  catalogId: string | undefined,
  resource: IcebergRestGrantResource | undefined,
  grants: readonly IcebergRestGrant[] | undefined,
  outcome: 'allowed' | 'denied' | 'error',
): Promise<void> {
  if (!options.auditStore || !options.resolveAuditPrincipal) {
    return;
  }
  const principal = await options.resolveAuditPrincipal(request);
  if (!principal) {
    return;
  }
  const resources = new Map<string, IcebergRestGrantResource>();
  for (const candidate of [
    ...(resource === undefined ? [] : [resource]),
    ...(grants ?? []).map((grant) => grant.resource),
  ]) {
    resources.set(authorizationResourceKey(candidate), candidate);
  }
  if (resources.size === 0) {
    resources.set('catalog', { type: 'catalog' });
  }
  await options.auditStore.record({
    id: randomUUID(),
    occurredAt: Date.now(),
    catalogId: catalogId ?? warehouseId ?? projectId ??
      managementAuditCatalogId,
    ...(projectId !== undefined && { projectId }),
    ...(warehouseId !== undefined && { warehouseId }),
    principal,
    action,
    resources: [...resources.values()],
    outcome,
  });
}
