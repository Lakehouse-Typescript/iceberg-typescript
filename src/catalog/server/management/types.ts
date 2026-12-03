import type {
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
} from '../../sql/catalog/registry.js';
import type {
  IcebergRestAuthorizationAuditStore,
  IcebergRestAuthorizationPrincipal,
  IcebergRestCatalogRoleStore,
  IcebergRestGrant,
  IcebergRestGrantManagementStore,
  IcebergRestGrantResource,
  IcebergRestServerCatalog,
} from '../types.js';

type Awaitable<Value> = Value | Promise<Value>;

export type ManagementAction =
  | 'project.list'
  | 'project.create'
  | 'project.read'
  | 'project.rename'
  | 'warehouse.list'
  | 'warehouse.create'
  | 'warehouse.read'
  | 'warehouse.rename'
  | 'warehouse.activate'
  | 'warehouse.deactivate'
  | 'deleted-tabular.list'
  | 'deleted-tabular.undrop'
  | 'deleted-tabular.purge'
  | 'task.create'
  | 'task.list'
  | 'task.read'
  | 'task.cancel'
  | 'task.stats'
  | 'maintenance-policy.list'
  | 'maintenance-policy.put'
  | 'maintenance-policy.delete'
  | 'maintenance-policy.resolve'
  | 'grant.list'
  | 'grant.apply'
  | 'role.list'
  | 'role.create'
  | 'role.read'
  | 'role.update'
  | 'role.delete'
  | 'role.binding.list'
  | 'role.binding.add'
  | 'role.binding.remove'
  | 'catalog-change.list'
  | 'audit.list';

export interface IcebergRestManagementAuthorizationContext {
  request: Request;
  action: ManagementAction;
  projectId?: string;
  warehouseId?: string;
  catalogId?: string;
  roleId?: string;
  identityRoleId?: string;
  principalId?: string;
  resource?: IcebergRestGrantResource;
  grants?: readonly IcebergRestGrant[];
}

export interface IcebergRestManagementHandlerOptions {
  registry: IcebergCatalogRegistry;
  loadWarehouseCatalog?: (
    warehouse: IcebergCatalogWarehouse,
  ) => Awaitable<IcebergRestServerCatalog>;
  authorize: (
    context: IcebergRestManagementAuthorizationContext,
  ) => Awaitable<boolean>;
  resolveAuditPrincipal?: (
    request: Request,
  ) => Awaitable<IcebergRestAuthorizationPrincipal | undefined>;
  grantStore?: IcebergRestGrantManagementStore;
  catalogRoleStore?: IcebergRestCatalogRoleStore;
  auditStore?: IcebergRestAuthorizationAuditStore;
  basePath?: string;
  maxRequestBytes?: number;
}
