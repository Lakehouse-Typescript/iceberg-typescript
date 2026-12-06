import { catalogError } from '../../errors.js';
import {
  defaultMaintenancePolicyPageSize,
  normalizeMaintenancePolicyContent,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
} from '../../sql/maintenance/policies.js';
import type {
  CatalogMaintenancePolicy,
} from '../../sql/maintenance/policies.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './types.js';
import { readJson } from '../rest/transport/json.js';
import { noContent } from '../rest/transport/protocol.js';
import { jsonResponse, pathComponent } from './wire.js';
import {
  authorizeWarehouse,
  loadWarehouseCatalog,
  requireWarehouse,
} from './warehouse.js';
import { parseManagementPageSize } from './page-size.js';

export async function routeMaintenancePolicyManagement(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  method: string,
  parts: string[],
  maxRequestBytes: number,
  actionState: { value: ManagementAction },
): Promise<Response | undefined> {
  if (parts[0] !== 'warehouse' || parts[2] !== 'maintenance-policies') {
    return;
  }
  const warehouseId = pathComponent(parts, 1);
  if (parts.length === 3 && method === 'GET') {
    actionState.value = 'maintenance-policy.list';
    return listPolicies(options, request, warehouseId);
  }
  if (parts.length === 3 && method === 'PUT') {
    actionState.value = 'maintenance-policy.put';
    return putPolicy(options, request, maxRequestBytes, warehouseId);
  }
  if (parts.length === 3 && method === 'DELETE') {
    actionState.value = 'maintenance-policy.delete';
    return deletePolicy(options, request, maxRequestBytes, warehouseId);
  }
  if (parts.length === 4 && parts[3] === 'resolve' && method === 'POST') {
    actionState.value = 'maintenance-policy.resolve';
    return resolvePolicies(options, request, maxRequestBytes, warehouseId);
  }
}

async function listPolicies(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(
    options, request, 'maintenance-policy.list', warehouse,
  );
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.listMaintenancePoliciesPage) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Maintenance policy storage is not available',
    );
  }
  const url = new URL(request.url);
  const pageSize = parseManagementPageSize(
    url.searchParams.get('pageSize'),
    'Invalid maintenance policy page size',
    defaultMaintenancePolicyPageSize,
  );
  const page = await catalog.listMaintenancePoliciesPage({
    pageToken: url.searchParams.get('pageToken') ?? '',
    pageSize,
  });
  return jsonResponse({
    policies: page.values.map(policyJson),
    'next-page-token': page.nextPageToken,
  });
}

async function putPolicy(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(
    options, request, 'maintenance-policy.put', warehouse,
  );
  const body = await readJson(request, maxRequestBytes);
  const type = normalizeMaintenancePolicyType(body.type);
  const scope = normalizeMaintenancePolicyScope(body.scope);
  const content = normalizeMaintenancePolicyContent(type, body.content);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.putMaintenancePolicy) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Maintenance policy storage is not available',
    );
  }
  const policy = await catalog.putMaintenancePolicy(type, scope, content);
  return jsonResponse(policyJson(policy), 200);
}

async function deletePolicy(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(
    options, request, 'maintenance-policy.delete', warehouse,
  );
  const body = await readJson(request, maxRequestBytes);
  const type = normalizeMaintenancePolicyType(body.type);
  const scope = normalizeMaintenancePolicyScope(body.scope);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.deleteMaintenancePolicy) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Maintenance policy storage is not available',
    );
  }
  if (!(await catalog.deleteMaintenancePolicy(type, scope))) {
    throw catalogError('CATALOG_NOT_FOUND', 'Maintenance policy not found');
  }
  return noContent();
}

async function resolvePolicies(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(
    options, request, 'maintenance-policy.resolve', warehouse,
  );
  const body = await readJson(request, maxRequestBytes);
  const scope = normalizeMaintenancePolicyScope(body.scope);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.getApplicableMaintenancePolicies) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Maintenance policy resolution is not available',
    );
  }
  const policies = await catalog.getApplicableMaintenancePolicies(scope);
  return jsonResponse({ policies });
}

function policyJson(policy: CatalogMaintenancePolicy): Record<string, unknown> {
  return {
    'policy-id': policy.id,
    type: policy.type,
    scope: policy.scope,
    content: policy.content,
    'updated-at': new Date(policy.updatedAt).toISOString(),
  };
}

