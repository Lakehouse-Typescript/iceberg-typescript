import { catalogError } from '../errors.js';
import { normalizeGrantChanges } from './grants.js';
import type {
  IcebergRestGrant,
  IcebergRestCatalogRoleStore,
  IcebergRestGrantManagementStore,
  IcebergRestGrantResource,
} from './types.js';
import { readJson, record } from './rest-json.js';
import {
  jsonResponse,
  pathComponent,
  requiredString,
} from './management-wire.js';

type GrantAction = 'grant.list' | 'grant.apply';

export type AuthorizeGrantManagementRequest = (
  request: Request,
  action: GrantAction,
  catalogId: string,
  resource?: IcebergRestGrantResource,
  grants?: readonly IcebergRestGrant[],
) => Promise<void>;

export async function routeGrantManagement(
  options: {
    grantStore?: IcebergRestGrantManagementStore;
    catalogRoleStore?: IcebergRestCatalogRoleStore;
  },
  request: Request,
  method: string,
  parts: string[],
  maxRequestBytes: number,
  authorize: AuthorizeGrantManagementRequest,
  setAction: (action: GrantAction) => void,
): Promise<Response | undefined> {
  if (
    parts.length !== 3 || parts[0] !== 'catalog' || parts[2] !== 'grants' ||
    (method !== 'GET' && method !== 'POST')
  ) {
    return;
  }
  const catalogId = pathComponent(parts, 1);
  if (!options.grantStore) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Authorization grant management is not configured',
    );
  }
  if (method === 'GET') {
    setAction('grant.list');
    const url = new URL(request.url);
    const resource = parseGrantResourceQuery(url);
    const query = {
      catalogId,
      resource,
      pageToken: url.searchParams.get('pageToken') ?? '',
      pageSize: parseGrantPageSize(url.searchParams.get('pageSize')),
    };
    await authorize(request, 'grant.list', catalogId, resource);
    const page = await options.grantStore.listResource(query);
    return jsonResponse({
      grants: page.grants,
      'next-page-token': page.nextPageToken,
    });
  }
  setAction('grant.apply');
  const body = await readJson(request, maxRequestBytes);
  const changes = parseGrantChanges(body, catalogId);
  await authorize(
    request,
    'grant.apply',
    catalogId,
    undefined,
    [...changes.writes, ...changes.deletes],
  );
  await requireCatalogRoles(options.catalogRoleStore, changes.writes);
  await options.grantStore.apply(changes);
  return new Response(null, {
    status: 204,
    headers: { 'cache-control': 'no-store' },
  });
}

async function requireCatalogRoles(
  store: IcebergRestCatalogRoleStore | undefined,
  grants: readonly IcebergRestGrant[],
): Promise<void> {
  const roleIds = [...new Set(grants.flatMap((grant) =>
    grant.subject.type === 'catalog-role' ? [grant.subject.id] : []
  ))];
  if (roleIds.length === 0) {
    return;
  }
  if (!store) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Catalog role storage is not configured',
    );
  }
  const catalogId = grants[0]?.catalogId;
  if (catalogId === undefined) {
    throw catalogError('INVALID_ARGUMENT', 'Missing grant catalog ID');
  }
  for (const roleId of roleIds) {
    if (!(await store.getCatalogRole(catalogId, roleId))) {
      throw catalogError('CATALOG_NOT_FOUND', 'Catalog role not found');
    }
  }
}

function parseGrantResourceQuery(url: URL): IcebergRestGrantResource {
  const resourceTypes = url.searchParams.getAll('resourceType');
  if (resourceTypes.length > 1) {
    throw catalogError('INVALID_ARGUMENT', 'Repeated grant resource type');
  }
  const resourceType = resourceTypes[0] ?? 'catalog';
  const namespace = url.searchParams.getAll('namespace');
  const names = url.searchParams.getAll('name');
  if (names.length > 1) {
    throw catalogError('INVALID_ARGUMENT', 'Repeated grant object name');
  }
  const name = names[0] ?? null;
  switch (resourceType) {
    case 'catalog':
      if (namespace.length || name !== null) {
        throw catalogError(
          'INVALID_ARGUMENT', 'Catalog grant query has no namespace or name',
        );
      }
      return { type: 'catalog' };
    case 'namespace':
      if (!namespace.length || name !== null) {
        throw catalogError(
          'INVALID_ARGUMENT', 'Namespace grant query requires namespace parts',
        );
      }
      return { type: 'namespace', namespace: parseNamespace(namespace) };
    case 'table':
    case 'view':
    case 'function':
      if (!namespace.length || name === null) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Object grant query requires namespace parts and a name',
        );
      }
      return {
        type: resourceType,
        identifier: { namespace: parseNamespace(namespace), name },
      };
    default:
      throw catalogError('INVALID_ARGUMENT', 'Invalid grant resource type');
  }
}

function parseNamespace(parts: readonly string[]) {
  if (parts.some((part) => !part.trim())) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant namespace');
  }
  return [...parts];
}

function parseGrantChanges(
  body: Record<string, unknown>,
  catalogId: string,
) {
  return normalizeGrantChanges({
    catalogId,
    writes: parseGrantList(body.writes, catalogId, 'grant writes'),
    deletes: parseGrantList(body.deletes, catalogId, 'grant deletes'),
  });
}

function parseGrantList(
  value: unknown,
  catalogId: string,
  label: string,
): IcebergRestGrant[] {
  if (value === undefined) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value.map((item: unknown) => {
    const entry = record(item, 'grant');
    const rawSubject = record(entry.subject, 'grant subject');
    const subjectType = requiredString(rawSubject.type, 'grant subject type');
    if (
      subjectType !== 'principal' && subjectType !== 'role' &&
      subjectType !== 'catalog-role'
    ) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid grant subject type');
    }
    const grant: IcebergRestGrant = {
      catalogId,
      subject: {
        type: subjectType,
        id: requiredString(rawSubject.id, 'grant subject ID'),
      },
      resource: parseGrantResource(entry.resource),
      action: requiredString(entry.action, 'grant action'),
    };
    return grant;
  });
}

function parseGrantResource(value: unknown): IcebergRestGrantResource {
  const source = record(value, 'grant resource');
  const type = requiredString(source.type, 'grant resource type');
  if (type === 'catalog') {
    return { type };
  }
  if (type === 'namespace') {
    return {
      type,
      namespace: parseNamespaceValue(source.namespace),
    };
  }
  if (type === 'table' || type === 'view' || type === 'function') {
    const identifier = record(source.identifier, 'grant identifier');
    return {
      type,
      identifier: {
        namespace: parseNamespaceValue(identifier.namespace),
        name: requiredString(identifier.name, 'grant object name'),
      },
    };
  }
  throw catalogError('INVALID_ARGUMENT', 'Invalid grant resource type');
}

function parseNamespaceValue(value: unknown): string[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant namespace');
  }
  const entries: unknown[] = value;
  const parts: string[] = [];
  for (const entry of entries) {
    if (typeof entry !== 'string') {
      throw catalogError('INVALID_ARGUMENT', 'Invalid grant namespace');
    }
    parts.push(entry);
  }
  return parseNamespace(parts);
}

function parseGrantPageSize(value: string | null): number {
  if (value === null) {
    return 100;
  }
  if (!/^\d+$/u.test(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant page size');
  }
  return Number(value);
}
