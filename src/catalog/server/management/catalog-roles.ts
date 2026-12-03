import { catalogError } from '../../errors.js';
import {
  normalizeCatalogRoleId,
  normalizeCatalogRoleProperties,
  normalizeCatalogRoleVersion,
  normalizeIdentityRoleId,
} from '../catalog-roles.js';
import type {
  IcebergRestGrantManagementStore,
  IcebergRestCatalogRole,
  IcebergRestCatalogRoleStore,
} from '../types.js';
import { readJson } from '../rest/transport/json.js';
import {
  jsonResponse,
  pathComponent,
  requiredString,
} from './wire.js';
import type { ManagementAction } from './types.js';

export type AuthorizeCatalogRoleManagement = (
  request: Request,
  action: ManagementAction,
  catalogId: string,
  roleId?: string,
  identityRoleId?: string,
) => Promise<void>;

interface CatalogRoleRouteContext {
  options: {
    catalogRoleStore?: IcebergRestCatalogRoleStore;
    grantStore?: IcebergRestGrantManagementStore;
  };
  request: Request;
  method: string;
  parts: string[];
  maxRequestBytes: number;
  authorize: AuthorizeCatalogRoleManagement;
  setAction: (action: ManagementAction) => void;
}

export async function routeCatalogRoleManagement(
  options: {
    catalogRoleStore?: IcebergRestCatalogRoleStore;
    grantStore?: IcebergRestGrantManagementStore;
  },
  request: Request,
  method: string,
  parts: string[],
  maxRequestBytes: number,
  authorize: AuthorizeCatalogRoleManagement,
  setAction: (action: ManagementAction) => void,
): Promise<Response | undefined> {
  if (parts[0] !== 'catalog') {
    return;
  }
  const context = {
    options,
    request,
    method,
    parts,
    maxRequestBytes,
    authorize,
    setAction,
  } satisfies CatalogRoleRouteContext;
  if (parts.length === 3 && parts[2] === 'roles') {
    return routeCatalogRoleCollection(context, pathComponent(parts, 1));
  }
  if (parts.length >= 4 && parts[2] === 'roles') {
    return routeCatalogRole(context, pathComponent(parts, 1));
  }
}

async function routeCatalogRoleCollection(
  context: CatalogRoleRouteContext,
  catalogId: string,
): Promise<Response | undefined> {
  if (context.method === 'GET') {
    context.setAction('role.list');
    const store = requireRoleStore(context.options.catalogRoleStore);
    await context.authorize(context.request, 'role.list', catalogId);
    const roles = await store.listCatalogRoles(catalogId);
    return jsonResponse({ roles: roles.map(catalogRoleJson) });
  }
  if (context.method === 'POST') {
    context.setAction('role.create');
    const body = await readJson(context.request, context.maxRequestBytes);
    const roleId = normalizeCatalogRoleId(
      requiredString(body['role-id'], 'catalog role ID'),
    );
    await context.authorize(
      context.request, 'role.create', catalogId, roleId,
    );
    const properties = body.properties === undefined
      ? {}
      : normalizeCatalogRoleProperties(body.properties);
    const store = requireRoleStore(context.options.catalogRoleStore);
    if (!(await store.getCatalogRole(catalogId, roleId))) {
      await removeCatalogRoleGrants(
        context.options.grantStore,
        catalogId,
        roleId,
      );
    }
    const role = await store.createCatalogRole({
      catalogId,
      id: roleId,
      properties,
    });
    return jsonResponse(catalogRoleJson(role), 201);
  }
}

async function routeCatalogRole(
  context: CatalogRoleRouteContext,
  catalogId: string,
): Promise<Response | undefined> {
  const roleId = normalizeCatalogRoleId(
    pathComponent(context.parts, 3),
  );
  if (context.parts.length === 4) {
    return routeCatalogRoleItem(context, catalogId, roleId);
  }
  if (context.parts[4] === 'bindings') {
    return routeCatalogRoleBindings(context, catalogId, roleId);
  }
}

async function routeCatalogRoleItem(
  context: CatalogRoleRouteContext,
  catalogId: string,
  roleId: string,
): Promise<Response | undefined> {
  if (context.method === 'GET') {
    context.setAction('role.read');
    await context.authorize(context.request, 'role.read', catalogId, roleId);
    const role = await requireRoleStore(
      context.options.catalogRoleStore,
    ).getCatalogRole(catalogId, roleId);
    if (!role) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
    return jsonResponse(catalogRoleJson(role));
  }
  if (context.method === 'PUT') {
    return updateCatalogRole(context, catalogId, roleId);
  }
  if (context.method === 'DELETE') {
    context.setAction('role.delete');
    await context.authorize(context.request, 'role.delete', catalogId, roleId);
    const roleStore = requireRoleStore(context.options.catalogRoleStore);
    if (!(await roleStore.getCatalogRole(catalogId, roleId))) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
    await removeCatalogRoleGrants(
      context.options.grantStore,
      catalogId,
      roleId,
    );
    const deleted = await roleStore.deleteCatalogRole(catalogId, roleId);
    if (!deleted) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
    return new Response(null, {
      status: 204,
      headers: { 'cache-control': 'no-store' },
    });
  }
}

async function removeCatalogRoleGrants(
  store: IcebergRestGrantManagementStore | undefined,
  catalogId: string,
  roleId: string,
): Promise<void> {
  if (!store) {
    return;
  }
  const grants = await store.list(catalogId);
  for (const grant of grants) {
    if (
      grant.subject.type === 'catalog-role' && grant.subject.id === roleId
    ) {
      await store.revoke(grant);
    }
  }
}

async function updateCatalogRole(
  context: CatalogRoleRouteContext,
  catalogId: string,
  roleId: string,
): Promise<Response> {
  context.setAction('role.update');
  const body = await readJson(context.request, context.maxRequestBytes);
  const currentVersion = normalizeCatalogRoleVersion(
    requiredVersion(body['current-version']),
  );
  const properties = normalizeCatalogRoleProperties(body.properties);
  await context.authorize(context.request, 'role.update', catalogId, roleId);
  const role = await requireRoleStore(
    context.options.catalogRoleStore,
  ).updateCatalogRole({ catalogId, id: roleId, currentVersion, properties });
  return jsonResponse(catalogRoleJson(role));
}

async function routeCatalogRoleBindings(
  context: CatalogRoleRouteContext,
  catalogId: string,
  roleId: string,
): Promise<Response | undefined> {
  if (context.parts.length === 5 && context.method === 'GET') {
    context.setAction('role.binding.list');
    await context.authorize(
      context.request, 'role.binding.list', catalogId, roleId,
    );
    const identityRoleIds = await requireRoleStore(
      context.options.catalogRoleStore,
    ).listIdentityRoles(catalogId, roleId);
    return jsonResponse({
      bindings: identityRoleIds.map((identityRoleId) => ({
        'identity-role-id': identityRoleId,
      })),
    });
  }
  if (context.parts.length === 5 && context.method === 'POST') {
    return addIdentityRoleBinding(context, catalogId, roleId);
  }
  if (context.parts.length === 6 && context.method === 'DELETE') {
    return removeIdentityRoleBinding(context, catalogId, roleId);
  }
}

async function addIdentityRoleBinding(
  context: CatalogRoleRouteContext,
  catalogId: string,
  roleId: string,
): Promise<Response> {
  context.setAction('role.binding.add');
  const body = await readJson(context.request, context.maxRequestBytes);
  const identityRoleId = normalizeIdentityRoleId(
    requiredString(body['identity-role-id'], 'identity role ID'),
  );
  await context.authorize(
    context.request,
    'role.binding.add',
    catalogId,
    roleId,
    identityRoleId,
  );
  await requireRoleStore(context.options.catalogRoleStore).bindIdentityRole(
    catalogId, roleId, identityRoleId,
  );
  return new Response(null, {
    status: 204,
    headers: { 'cache-control': 'no-store' },
  });
}

async function removeIdentityRoleBinding(
  context: CatalogRoleRouteContext,
  catalogId: string,
  roleId: string,
): Promise<Response> {
  const identityRoleId = normalizeIdentityRoleId(
    pathComponent(context.parts, 5),
  );
  context.setAction('role.binding.remove');
  await context.authorize(
    context.request,
    'role.binding.remove',
    catalogId,
    roleId,
    identityRoleId,
  );
  await requireRoleStore(context.options.catalogRoleStore).unbindIdentityRole(
    catalogId, roleId, identityRoleId,
  );
  return new Response(null, {
    status: 204,
    headers: { 'cache-control': 'no-store' },
  });
}

function requireRoleStore(
  store: IcebergRestCatalogRoleStore | undefined,
): IcebergRestCatalogRoleStore {
  if (!store) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Catalog role management is not configured',
    );
  }
  return store;
}

function catalogRoleJson(
  role: IcebergRestCatalogRole,
): Record<string, unknown> {
  return {
    'catalog-id': role.catalogId,
    'role-id': role.id,
    properties: role.properties,
    'created-at': new Date(role.createdAt).toISOString(),
    'last-updated-at': new Date(role.lastUpdatedAt).toISOString(),
    'entity-version': role.entityVersion,
  };
}

function requiredVersion(value: unknown): number {
  if (typeof value !== 'number') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid catalog role version');
  }
  return value;
}
