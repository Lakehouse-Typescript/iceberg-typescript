import { catalogError } from '../errors.js';
import type {
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
} from '../sql/registry.js';
import { authorizeManagement } from './management-access.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './management-types.js';
import type { IcebergRestServerCatalog } from './types.js';

export async function authorizeWarehouse(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  action: ManagementAction,
  warehouse: IcebergCatalogWarehouse,
): Promise<void> {
  await authorizeManagement(
    options,
    request,
    action,
    warehouse.projectId,
    warehouse.id,
    warehouse.catalogName,
  );
}

export async function loadWarehouseCatalog(
  options: IcebergRestManagementHandlerOptions,
  warehouse: IcebergCatalogWarehouse,
): Promise<IcebergRestServerCatalog> {
  if (!options.loadWarehouseCatalog) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Warehouse catalog access is not configured',
    );
  }
  return options.loadWarehouseCatalog(warehouse);
}

export async function requireWarehouse(
  registry: IcebergCatalogRegistry,
  id: string,
): Promise<IcebergCatalogWarehouse> {
  const warehouse = await registry.getWarehouse(id);
  if (!warehouse) {
    throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
  }
  return warehouse;
}
