import { catalogError, managementErrorResponse } from '../errors.js';
import { routeAudit } from './management-audit.js';
import { routeCatalogChangeEvents } from './management-catalog-events.js';
import {
  routeDeletedTabularManagement,
} from './management-deleted-tabulars.js';
import { routeTaskManagement } from './management-tasks.js';
import { routeMaintenancePolicyManagement }
  from './management-maintenance-policies.js';
import { routeGrantManagement } from './management-grants.js';
import { routeCatalogRoleManagement } from './management-catalog-roles.js';
import {
  authorizeManagement as authorize,
  isManagementAuthorized as isAuthorized,
} from './management-access.js';
import type {
  IcebergCatalogProject,
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
} from '../sql/registry.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './management-types.js';
export type {
  IcebergRestManagementAuthorizationContext,
  IcebergRestManagementHandlerOptions,
} from './management-types.js';
import { readJson } from './rest-json.js';
import {
  filterWarehouseStatus,
  jsonResponse,
  normalizedBasePath,
  optionalString,
  pathComponent,
  projectJson,
  requestPath,
  requiredString,
  selectProjectId,
  warehouseJson,
} from './management-wire.js';

type Awaitable<Value> = Value | Promise<Value>;

const defaultMaxRequestBytes = 1024 * 1024;

/** Create authenticated project and warehouse management endpoints. */
export function createIcebergRestManagementHandler(
  options: IcebergRestManagementHandlerOptions,
): (request: Request) => Promise<Response> {
  validateOptions(options);
  const basePath = normalizedBasePath(options.basePath ?? '/management/v1');
  const maxRequestBytes = options.maxRequestBytes ?? defaultMaxRequestBytes;
  if (!Number.isSafeInteger(maxRequestBytes) || maxRequestBytes < 1) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid management request size limit',
    );
  }
  return async (request) => {
    const actionState: { value: ManagementAction } = {
      value: 'project.list',
    };
    try {
      const { method, parts } = requestPath(basePath, request);
      const routed = await routeGrantManagement(
        options,
        request,
        method,
        parts,
        maxRequestBytes,
        (grantRequest, action, catalogId, resource, grants) => authorize(
          options,
          grantRequest,
          action,
          undefined,
          undefined,
          catalogId,
          undefined,
          resource,
          grants,
        ),
        (action) => { actionState.value = action; },
      ) ?? await routeAudit(
        options,
        request,
        method,
        parts,
        () => { actionState.value = 'audit.list'; },
        (auditRequest, query) => authorize(
          options,
          auditRequest,
          'audit.list',
          undefined,
          undefined,
          query.catalogId,
          query.principalId,
        ),
      ) ?? await routeCatalogRoleManagement(
        options,
        request,
        method,
        parts,
        maxRequestBytes,
        (roleRequest, action, catalogId, roleId, identityRoleId) => authorize(
          options,
          roleRequest,
          action,
          undefined,
          undefined,
          catalogId,
          undefined,
          undefined,
          undefined,
          roleId,
          identityRoleId,
        ),
        (action) => { actionState.value = action; },
      ) ?? await routeProject(
        options, request, method, parts, maxRequestBytes, actionState,
      ) ?? await routeWarehouse(
        options, request, method, parts, maxRequestBytes, actionState,
      );
      if (routed) {
        return routed;
      }
      throw catalogError(
        'CATALOG_NOT_FOUND', 'Management endpoint not found',
      );
    } catch (error) {
      return managementErrorResponse(error, actionState.value);
    }
  };
}

async function routeProject(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  method: string,
  parts: string[],
  maxRequestBytes: number,
  actionState: { value: ManagementAction },
): Promise<Response | undefined> {
  if (parts[0] !== 'project') {
    return;
  }
  if (parts.length === 1 && method === 'GET') {
    actionState.value = 'project.list';
    return listProjects(options, request);
  }
  if (parts.length === 1 && method === 'POST') {
    actionState.value = 'project.create';
    return createProject(options, request, maxRequestBytes);
  }
  if (parts.length === 2 && method === 'GET') {
    actionState.value = 'project.read';
    return getProject(options, request, pathComponent(parts, 1));
  }
  if (
    parts.length === 3 && parts[2] === 'rename' && method === 'POST'
  ) {
    actionState.value = 'project.rename';
    return renameProject(
      options, request, maxRequestBytes, pathComponent(parts, 1),
    );
  }
  if (parts.length === 3 && parts[2] === 'warehouse') {
    const projectId = pathComponent(parts, 1);
    if (method === 'GET') {
      actionState.value = 'warehouse.list';
      return listWarehouses(options, request, projectId);
    }
    if (method === 'POST') {
      actionState.value = 'warehouse.create';
      return createWarehouse(options, request, maxRequestBytes, projectId);
    }
  }
}

async function routeWarehouse(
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
  if (parts.length === 1 && method === 'GET') {
    actionState.value = 'warehouse.list';
    return listWarehouses(options, request);
  }
  if (parts.length === 1 && method === 'POST') {
    actionState.value = 'warehouse.create';
    return createWarehouse(options, request, maxRequestBytes);
  }
  if (parts.length === 2 && method === 'GET') {
    actionState.value = 'warehouse.read';
    return getWarehouse(options, request, pathComponent(parts, 1));
  }
  const catalogChangeEvents = await routeCatalogChangeEvents(
    options,
    request,
    method,
    parts,
    (action) => { actionState.value = action; },
  );
  if (catalogChangeEvents) {
    return catalogChangeEvents;
  }
  const taskRoute = await routeTaskManagement(
    options, request, method, parts, maxRequestBytes, actionState,
  );
  if (taskRoute) {
    return taskRoute;
  }
  const maintenancePolicyRoute = await routeMaintenancePolicyManagement(
    options, request, method, parts, maxRequestBytes, actionState,
  );
  if (maintenancePolicyRoute) {
    return maintenancePolicyRoute;
  }
  const deletedTabularRoute = await routeDeletedTabularManagement(
    options, request, method, parts, maxRequestBytes, actionState,
  );
  if (deletedTabularRoute) {
    return deletedTabularRoute;
  }
  if (parts.length === 3 && method === 'POST') {
    const id = pathComponent(parts, 1);
    if (parts[2] === 'rename') {
      actionState.value = 'warehouse.rename';
      return renameWarehouse(options, request, maxRequestBytes, id);
    }
    if (parts[2] === 'activate') {
      actionState.value = 'warehouse.activate';
      return setWarehouseStatus(options, request, id, 'active');
    }
    if (parts[2] === 'deactivate') {
      actionState.value = 'warehouse.deactivate';
      return setWarehouseStatus(options, request, id, 'inactive');
    }
  }
}

async function listProjects(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
): Promise<Response> {
  const projects = await options.registry.listProjects();
  const visible = await filterAuthorized(
    projects,
    (project) => options.authorize({
      request,
      action: 'project.read',
      projectId: project.id,
    }),
  );
  return jsonResponse({ projects: visible.map(projectJson) });
}

async function createProject(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
): Promise<Response> {
  await authorize(options, request, 'project.create');
  const body = await readJson(request, maxRequestBytes);
  const id = optionalString(body['project-id'], 'project ID');
  const name = requiredString(body['project-name'], 'project name');
  const project = await options.registry.createProject({
    ...(id !== undefined && { id }),
    name,
  });
  return jsonResponse(projectJson(project), 201);
}

async function getProject(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  id: string,
): Promise<Response> {
  const project = await options.registry.getProject(id);
  if (!project) {
    throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
  }
  await authorize(options, request, 'project.read', project.id);
  return jsonResponse(projectJson(project));
}

async function renameProject(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  id: string,
): Promise<Response> {
  const project = await requireProject(options.registry, id);
  await authorize(options, request, 'project.rename', project.id);
  const body = await readJson(request, maxRequestBytes);
  const name = requiredString(body['new-name'], 'project name');
  return jsonResponse(projectJson(
    await options.registry.renameProject(project.id, name),
  ));
}

async function listWarehouses(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  pathProjectId?: string,
): Promise<Response> {
  const projectId = selectProjectId(request, pathProjectId);
  const projects = projectId
    ? [await requireProject(options.registry, projectId)]
    : await options.registry.listProjects();
  const warehouses: IcebergCatalogWarehouse[] = [];
  for (const project of projects) {
    const projectAllowed = await isAuthorized(
      options,
      request,
      'warehouse.list',
      project.id,
    );
    if (!projectAllowed) {
      continue;
    }
    const scoped = await options.registry.listWarehouses(project.id);
    const filtered = filterWarehouseStatus(request, scoped);
    const visible = await filterAuthorized(
      filtered,
      (warehouse) => options.authorize({
        request,
        action: 'warehouse.read',
        projectId: warehouse.projectId,
        warehouseId: warehouse.id,
      }),
    );
    warehouses.push(...visible);
  }
  return jsonResponse({ warehouses: warehouses.map(warehouseJson) });
}

async function createWarehouse(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  pathProjectId?: string,
): Promise<Response> {
  const body = await readJson(request, maxRequestBytes);
  const projectId = selectProjectId(request, pathProjectId, body['project-id']);
  if (!projectId) {
    throw catalogError(
      'INVALID_ARGUMENT', 'A project ID is required to create a warehouse',
    );
  }
  await requireProject(options.registry, projectId);
  await authorize(options, request, 'warehouse.create', projectId);
  const id = optionalString(body['warehouse-id'], 'warehouse ID');
  const name = requiredString(body['warehouse-name'], 'warehouse name');
  const storageLocation = requiredString(
    body['storage-location'],
    'storage location',
  );
  const credentialRef = optionalString(
    body['credential-reference'],
    'credential reference',
  );
  const warehouse = await options.registry.createWarehouse({
    ...(id !== undefined && { id }),
    projectId,
    name,
    storageLocation,
    ...(credentialRef !== undefined && { credentialRef }),
  });
  return jsonResponse(warehouseJson(warehouse), 201);
}

async function getWarehouse(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  id: string,
): Promise<Response> {
  const warehouse = await options.registry.getWarehouse(id);
  if (!warehouse) {
    throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
  }
  await authorize(
    options,
    request,
    'warehouse.read',
    warehouse.projectId,
    warehouse.id,
  );
  return jsonResponse(warehouseJson(warehouse));
}

async function renameWarehouse(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  maxRequestBytes: number,
  id: string,
): Promise<Response> {
  const warehouse = await options.registry.getWarehouse(id);
  if (!warehouse) {
    throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
  }
  await authorize(
    options,
    request,
    'warehouse.rename',
    warehouse.projectId,
    warehouse.id,
  );
  const body = await readJson(request, maxRequestBytes);
  const name = requiredString(body['new-name'], 'warehouse name');
  return jsonResponse(warehouseJson(
    await options.registry.renameWarehouse(warehouse.id, name),
  ));
}

async function setWarehouseStatus(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  id: string,
  status: 'active' | 'inactive',
): Promise<Response> {
  const warehouse = await options.registry.getWarehouse(id);
  if (!warehouse) {
    throw catalogError('CATALOG_NOT_FOUND', 'Warehouse not found');
  }
  const action = status === 'active'
    ? 'warehouse.activate'
    : 'warehouse.deactivate';
  await authorize(
    options,
    request,
    action,
    warehouse.projectId,
    warehouse.id,
  );
  return jsonResponse(warehouseJson(
    await options.registry.setWarehouseStatus(warehouse.id, status),
  ));
}

async function requireProject(
  registry: IcebergCatalogRegistry,
  id: string,
): Promise<IcebergCatalogProject> {
  const project = await registry.getProject(id);
  if (!project) {
    throw catalogError('CATALOG_NOT_FOUND', 'Project not found');
  }
  return project;
}

async function filterAuthorized<Value>(
  values: readonly Value[],
  authorizeValue: (value: Value) => Awaitable<boolean>,
): Promise<Value[]> {
  const results = await Promise.all(values.map(async (value) => ({
    value,
    allowed: (await authorizeValue(value)) === true,
  })));
  return results
    .filter((result) => result.allowed)
    .map((result) => result.value);
}

function validateOptions(
  options: IcebergRestManagementHandlerOptions,
): void {
  if (
    !options || typeof options !== 'object' ||
    !options.registry || typeof options.authorize !== 'function'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Management authorization is required',
    );
  }
}
