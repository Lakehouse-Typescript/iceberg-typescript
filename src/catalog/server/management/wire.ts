import { catalogError } from '../../errors.js';
import { stringifyIcebergJson } from '../../../metadata/json.js';
import type { IcebergCatalogProject, IcebergCatalogWarehouse } from
  '../../sql/catalog/registry.js';
import { decodePathPart, normalizedBasePath } from
  '../rest/transport/protocol.js';

export { normalizedBasePath };
export { managementErrorResponse } from '../../errors.js';

export function requestPath(
  basePath: string,
  request: Request,
): { method: string; parts: string[] } {
  const url = new URL(request.url);
  const rawPath = url.pathname;
  if (rawPath !== basePath && !rawPath.startsWith(basePath + '/')) {
    throw catalogError('CATALOG_NOT_FOUND', 'No management endpoint');
  }
  const remainder = rawPath.slice(basePath.length).replace(/^\/+|\/+$/gu, '');
  const parts = remainder ? remainder.split('/').map(decodePathPart) : [];
  return { method: request.method.toUpperCase(), parts };
}

export function pathComponent(parts: readonly string[], index: number): string {
  const value = parts[index];
  if (!value) {
    throw catalogError(
      'CATALOG_NOT_FOUND', 'Management endpoint not found',
    );
  }
  return value;
}

export function requiredString(value: unknown, label: string): string {
  if (typeof value !== 'string' || !value.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value;
}

export function optionalString(
  value: unknown,
  label: string,
): string | undefined {
  if (value === undefined || value === null) {
    return;
  }
  return requiredString(value, label);
}

export function selectProjectId(
  request: Request,
  pathProjectId?: string,
  bodyProjectId?: unknown,
): string | undefined {
  const url = new URL(request.url);
  const header = request.headers.get('x-project-id') ?? undefined;
  const query = url.searchParams.get('projectId') ?? undefined;
  const body = optionalString(bodyProjectId, 'project ID');
  const values = [pathProjectId, header, query, body].filter(
    (value): value is string => value !== undefined,
  );
  if (values.some((value) => value !== values[0])) {
    throw catalogError('INVALID_ARGUMENT', 'Conflicting project IDs');
  }
  return values[0];
}

export function filterWarehouseStatus(
  request: Request,
  warehouses: readonly IcebergCatalogWarehouse[],
): IcebergCatalogWarehouse[] {
  const url = new URL(request.url);
  const status = url.searchParams.get('warehouseStatus');
  const includeDeactivated = url.searchParams.get('include_deactivated');
  if (status !== null && status !== 'active' && status !== 'inactive') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid warehouse status filter',
    );
  }
  if (
    includeDeactivated !== null &&
    includeDeactivated !== 'true' &&
    includeDeactivated !== 'false'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid warehouse status filter',
    );
  }
  return warehouses.filter((warehouse) =>
    status !== null
      ? warehouse.status === status
      : includeDeactivated === 'true' || warehouse.status === 'active'
  );
}

export function projectJson(
  project: IcebergCatalogProject,
): Record<string, unknown> {
  return {
    'project-id': project.id,
    'project-name': project.name,
    'created-at': new Date(project.createdAt).toISOString(),
  };
}

export function warehouseJson(
  warehouse: IcebergCatalogWarehouse,
): Record<string, unknown> {
  return {
    id: warehouse.id,
    'warehouse-id': warehouse.id,
    'project-id': warehouse.projectId,
    name: warehouse.name,
    'warehouse-name': warehouse.name,
    'storage-location': warehouse.storageLocation,
    ...(warehouse.credentialRef !== undefined && {
      'credential-reference': warehouse.credentialRef,
    }),
    status: warehouse.status,
    'created-at': new Date(warehouse.createdAt).toISOString(),
  };
}

export function jsonResponse(value: unknown, status = 200): Response {
  return new Response(stringifyIcebergJson(value), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
    },
  });
}

