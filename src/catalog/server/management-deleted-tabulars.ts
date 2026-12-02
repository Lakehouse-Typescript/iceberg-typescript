import { catalogError } from '../errors.js';
import type { DeletedCatalogTabular } from '../types.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './management-types.js';
import { readJson } from './rest-json.js';
import { noContent } from './rest-protocol.js';
import { jsonResponse, pathComponent } from './management-wire.js';
import {
  authorizeWarehouse,
  loadWarehouseCatalog,
  requireWarehouse,
} from './management-warehouse.js';

export async function routeDeletedTabularManagement(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  method: string,
  parts: string[],
  maxRequestBytes: number,
  actionState: { value: ManagementAction },
): Promise<Response | undefined> {
  if (parts[0] !== 'warehouse') {
    return;
  }
  if (
    parts.length === 3 && parts[2] === 'deleted-tabulars' && method === 'GET'
  ) {
    actionState.value = 'deleted-tabular.list';
    return listDeletedTabulars(options, request, pathComponent(parts, 1));
  }
  if (
    parts.length === 5 && parts[2] === 'deleted-tabulars' &&
    parts[4] === 'undrop' && method === 'POST'
  ) {
    actionState.value = 'deleted-tabular.undrop';
    return restoreDeletedTabular(
      options,
      request,
      pathComponent(parts, 1),
      pathComponent(parts, 3),
    );
  }
  if (
    parts.length === 4 && parts[2] === 'deleted-tabulars' &&
    parts[3] === 'purge-expired' && method === 'POST'
  ) {
    actionState.value = 'deleted-tabular.purge';
    return purgeExpiredDeletedTabulars(
      options,
      request,
      maxRequestBytes,
      pathComponent(parts, 1),
    );
  }
}

async function listDeletedTabulars(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(options, request, 'deleted-tabular.list', warehouse);
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.listDeletedTabularsPage) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Deleted object listing is not available',
    );
  }
  const url = new URL(request.url);
  const pageSizeValue = url.searchParams.get('pageSize');
  const pageSize = pageSizeValue === null ? 100 : Number(pageSizeValue);
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 1000) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid deleted object page size',
    );
  }
  const page = await catalog.listDeletedTabularsPage({
    catalogName: warehouse.catalogName,
    pageToken: url.searchParams.get('pageToken') ?? '',
    pageSize,
  });
  return jsonResponse({
    'deleted-tabulars': page.values.map((value) =>
      deletedTabularJson(value, warehouse.id)
    ),
    'next-page-token': page.nextPageToken,
  });
}

async function restoreDeletedTabular(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  warehouseId: string,
  deletedId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(
    options, request, 'deleted-tabular.undrop', warehouse,
  );
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.restoreDeletedTabular) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Deleted object restore is not available',
    );
  }
  if (!(await catalog.restoreDeletedTabular(deletedId))) {
    throw catalogError('CATALOG_NOT_FOUND', 'Deleted object not found');
  }
  return noContent();
}

async function purgeExpiredDeletedTabulars(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  warehouseId: string,
): Promise<Response> {
  const warehouse = await requireWarehouse(options.registry, warehouseId);
  await authorizeWarehouse(
    options, request, 'deleted-tabular.purge', warehouse,
  );
  const body = await readJson(request, maxRequestBytes);
  const limit = Number(body.limit ?? 100);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1000) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid purge batch limit');
  }
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.purgeExpiredDeletedTabulars) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Expired deleted object cleanup is not available',
    );
  }
  return jsonResponse(await catalog.purgeExpiredDeletedTabulars(limit));
}

function deletedTabularJson(
  value: DeletedCatalogTabular,
  warehouseId: string,
): Record<string, unknown> {
  return {
    'deleted-id': value.id,
    type: value.type,
    namespace: value.identifier.namespace,
    name: value.identifier.name,
    'deleted-at': new Date(value.deletedAt).toISOString(),
    'expiration-date': new Date(value.expiresAt).toISOString(),
    'warehouse-id': warehouseId,
  };
}

