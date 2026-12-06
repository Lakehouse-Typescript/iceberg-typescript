import { catalogError } from '../../../errors.js';
import type {
  Namespace,
  TableIdentifier,
} from '../../../types.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import { commitTransaction } from '../table/transactions.js';
import { commitTable } from '../table/commit.js';
import { renameTable } from '../table/admin.js';
import {
  registerView,
  renameView,
  routeViewNamespace,
} from '../table/views.js';
import {
  createOptions,
  simpleJsonResponse,
  namespace,
  noContent,
  readJson,
  readNamespacePath,
  string,
  stringArray,
  stringMap,
  authorizeRestRequest,
} from './protocol.js';
import {
  tableJsonResponse,
  authorizeVendedCredentialAccess,
} from '../table/response.js';
import { runIdempotentMutation } from './idempotency.js';
import { routeFunctions } from './functions.js';
import {
  dropTable,
  headNamespace,
  headTable,
  loadTable,
} from '../table/actions.js';
import { routeTableSubresource } from '../table/routes.js';
import { listIcebergResources } from './listings.js';
import { issueOAuthToken } from '../../oauth-tokens.js';
import { createStagedTable } from '../table/staged-create.js';
import { routeSqlIfMatched } from './sql-route.js';

interface NamespaceAccess {
  namespace?: Namespace;
  identifier?: TableIdentifier;
}

async function authorize(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource: NamespaceAccess = {},
): Promise<void> {
  await authorizeRestRequest(context, request, actionState, action, resource);
}

async function requestBody(
  context: RestServerContext,
  request: Request,
): Promise<Record<string, unknown>> {
  return readJson(request, context.maxRequestBytes);
}

export async function dispatchRestRequest(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  parts: string[],
  actionState: RestActionState,
): Promise<Response> {
  const sqlRoute = routeSqlIfMatched(
    context, request, parts, method, actionState,
  );
  if (sqlRoute) {
    const response = await sqlRoute;
    if (response) {
      return response;
    }
  }
  if (parts.length === 1 && parts[0] === 'config' && method === 'GET') {
    await authorize(context, request, actionState, 'catalog.read');
    return simpleJsonResponse({
      defaults: context.defaults,
      overrides: context.overrides,
      endpoints: context.advertised,
      ...(context.idempotency && {
        'idempotency-key-lifetime': context.idempotency.keyLifetime,
      }),
    });
  }
  if (
    parts.length === 2 && parts[0] === 'oauth' && parts[1] === 'tokens' &&
    method === 'POST' && context.options.issueOAuthToken
  ) {
    return issueOAuthToken(context.options.issueOAuthToken, request);
  }
  if (parts[0] === 'namespaces') {
    return routeNamespaces(context, request, url, method, parts, actionState);
  }
  if (
    parts[0] === 'tables' &&
    parts[1] === 'rename' &&
    parts.length === 2 &&
    method === 'POST'
  ) {
    return renameTable(context, request, actionState);
  }
  if (
    parts[0] === 'views' &&
    parts[1] === 'rename' &&
    parts.length === 2 &&
    method === 'POST'
  ) {
    return renameView(context, request, actionState);
  }
  if (
    parts[0] === 'transactions' &&
    parts[1] === 'commit' &&
    parts.length === 2 &&
    method === 'POST'
  ) {
    return commitTransaction(context, request, actionState);
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

async function routeNamespaces(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  parts: string[],
  actionState: RestActionState,
): Promise<Response> {
  if (parts.length === 1) {
    return namespaceCollection(context, request, url, method, actionState);
  }
  const target = namespace(
    readNamespacePath(parts[1] ?? '', context.separator),
    context.separator,
  );
  if (parts.length === 2) {
    return namespaceResource(context, request, method, target, actionState);
  }
  if (
    parts.length === 3 &&
    parts[2] === 'properties' &&
    method === 'POST'
  ) {
    return updateNamespaceProperties(
      context, request, target, actionState,
    );
  }
  if (parts[2] === 'register' && method === 'POST' && parts.length === 3) {
    return registerTable(context, request, target, actionState);
  }
  if (
    parts[2] === 'register-view' &&
    method === 'POST' &&
    parts.length === 3
  ) {
    return registerView(context, request, target, actionState);
  }
  if (parts[2] === 'views') {
    return routeViewNamespace(
      context,
      request,
      url,
      method,
      target,
      parts.slice(2),
      actionState,
    );
  }
  if (parts[2] === 'functions') {
    return routeFunctions(
      context,
      request,
      url,
      method,
      target,
      parts.slice(2),
      actionState,
    );
  }
  if (parts[2] === 'tables') {
    if (parts.length === 3) {
      return tableCollection(
        context, request, url, method, target, actionState,
      );
    }
    if (parts.length >= 4) {
      return tableResource(
        context, request, url, method, target, parts, actionState,
      );
    }
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

async function namespaceCollection(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  actionState: RestActionState,
): Promise<Response> {
  if (method === 'GET') {
    const parentValue = url.searchParams.get('parent');
    const parent = parentValue ? parentValue.split(context.separator) : [];
    if (parent.some((part) => !part)) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid parent namespace');
    }
    const listNamespacesPage = context.catalog.listNamespacesPage?.bind(
      context.catalog,
    );
    return listIcebergResources<Namespace, Namespace>({
      context,
      request,
      url,
      actionState,
      listAction: 'namespace.list',
      itemAction: 'namespace.read',
      parent,
      responseField: 'namespaces',
      listAll: () => context.catalog.listNamespaces(parent, {
        signal: request.signal,
      }),
      listPage: listNamespacesPage
        ? (options) => listNamespacesPage(parent, options)
        : undefined,
      itemResource: (namespace) => ({ namespace }),
      serialize: (namespace) => namespace,
    });
  }
  if (method === 'POST') {
    const input = await requestBody(context, request);
    const target = namespace(input.namespace, context.separator);
    await authorize(context, request, actionState, 'namespace.create', {
      namespace: target,
    });
    return runIdempotentMutation(context, actionState, async () => {
      const properties = input.properties === undefined
        ? {}
        : stringMap(input.properties, 'namespace properties');
      let responseProperties: Record<string, string>;
      if (context.catalog.createNamespaceWithResponseProperties) {
        responseProperties = await context.catalog
          .createNamespaceWithResponseProperties(target, properties, {
            signal: request.signal,
          });
      } else {
        await context.catalog.createNamespace(target, properties, {
          signal: request.signal,
        });
        responseProperties = await context.catalog.loadNamespace(target);
      }
      return simpleJsonResponse({
        namespace: target,
        properties: responseProperties,
      });
    });
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

async function namespaceResource(
  context: RestServerContext,
  request: Request,
  method: string,
  target: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  if (method === 'GET') {
    await authorize(context, request, actionState, 'namespace.read', {
      namespace: target,
    });
    return simpleJsonResponse({
      namespace: target,
      properties: await context.catalog.loadNamespace(target),
    });
  }
  if (method === 'HEAD') {
    return headNamespace(context, request, target, actionState, authorize);
  }
  if (method === 'DELETE') {
    await authorize(context, request, actionState, 'namespace.drop', {
      namespace: target,
    });
    return runIdempotentMutation(context, actionState, async () => {
      if (!(await context.catalog.dropNamespace(target))) {
        throw catalogError(
          'CATALOG_NOT_FOUND', 'No such catalog namespace',
        );
      }
      return noContent();
    });
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

async function updateNamespaceProperties(
  context: RestServerContext,
  request: Request,
  target: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  await authorize(
    context,
    request,
    actionState,
    'namespace.update-properties',
    { namespace: target },
  );
  return runIdempotentMutation(context, actionState, async () => {
    const input = await requestBody(context, request);
    const updates = input.updates === undefined
      ? undefined
      : stringMap(input.updates, 'namespace property updates');
    const removals = input.removals === undefined
      ? undefined
      : stringArray(input.removals, 'namespace property removals');
    const result = await context.catalog.updateNamespaceProperties(target, {
      ...(updates && { updates }),
      ...(removals !== undefined && { removals }),
    });
    return simpleJsonResponse(result);
  });
}

async function tableCollection(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  target: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  if (method === 'GET') {
    const listTablesPage = context.catalog.listTablesPage?.bind(
      context.catalog,
    );
    return listIcebergResources<
      TableIdentifier,
      { namespace: Namespace; name: string }
    >({
      context,
      request,
      url,
      actionState,
      listAction: 'table.list',
      itemAction: 'table.read',
      parent: target,
      responseField: 'identifiers',
      listAll: () => context.catalog.listTables(target, {
        signal: request.signal,
      }),
      listPage: listTablesPage
        ? (options) => listTablesPage(target, options)
        : undefined,
      itemResource: (identifier) => ({
        namespace: identifier.namespace,
        identifier,
      }),
      serialize: ({ namespace: ns, name }) => ({ namespace: ns, name }),
    });
  }
  if (method === 'POST') {
    return createTable(context, request, target, actionState);
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

async function createTable(
  context: RestServerContext,
  request: Request,
  target: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  const input = await requestBody(context, request);
  const id = {
    namespace: target,
    name: string(input.name, 'table name'),
  };
  await authorize(context, request, actionState, 'table.create', {
    namespace: target,
    identifier: id,
  });
  const credentialAccess = await authorizeVendedCredentialAccess(
    context, request, actionState, id,
  );
  return runIdempotentMutation(context, actionState, async () => {
    if (
      input['stage-create'] !== undefined &&
      typeof input['stage-create'] !== 'boolean'
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Expected boolean stage-create',
      );
    }
    await context.catalog.loadNamespace(target);
    const created = createOptions(input, context);
    if (input['stage-create'] === true) {
      return createStagedTable(
        context, request, actionState, id, created, credentialAccess,
      );
    }
    const table = await context.catalog.createTable(id, created.schema, {
      ...created.options,
      signal: request.signal,
    });
    return tableJsonResponse(
      context,
      request,
      actionState,
      id,
      table.metadata,
      table.metadataLocation,
      credentialAccess,
    );
  });
}

async function registerTable(
  context: RestServerContext,
  request: Request,
  target: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  const input = await requestBody(context, request);
  const id = {
    namespace: target,
    name: string(input.name, 'table name'),
  };
  await authorize(context, request, actionState, 'table.create', {
    namespace: target,
    identifier: id,
  });
  const credentialAccess = await authorizeVendedCredentialAccess(
    context, request, actionState, id,
  );
  return runIdempotentMutation(context, actionState, async () => {
    const metadataLocation = string(
      input['metadata-location'], 'metadata location',
    );
    await context.catalog.loadNamespace(target);
    const table = await context.catalog.registerTable(id, metadataLocation);
    return tableJsonResponse(
      context,
      request,
      actionState,
      id,
      table.metadata,
      table.metadataLocation,
      credentialAccess,
    );
  });
}

async function tableResource(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  target: Namespace,
  parts: string[],
  actionState: RestActionState,
): Promise<Response> {
  const id = { namespace: target, name: parts[3] ?? '' };
  if (!id.name) {
    throw catalogError('INVALID_ARGUMENT', 'Missing table name');
  }
  if (
    parts.length === 4 && (method === 'GET' || method === 'HEAD')
  ) {
    return method === 'GET'
      ? loadTable(context, request, id, actionState, authorize)
      : headTable(context, request, id, actionState, authorize);
  }
  if (parts.length === 4 && method === 'POST') {
    return commitTable(context, request, id, actionState);
  }
  if (parts.length === 4 && method === 'DELETE') {
    return dropTable(context, request, url, id, actionState, authorize);
  }
  const subresource = routeTableSubresource(
    context,
    request,
    url,
    method,
    id,
    parts,
    actionState,
    authorize,
  );
  if (subresource) {
    return subresource;
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

