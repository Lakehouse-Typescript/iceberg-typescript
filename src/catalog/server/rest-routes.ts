import { IcebergError } from '../../errors.js';
import type { TableMetadata } from '../../metadata/types.js';
import type {
  Namespace,
  TableIdentifier,
} from '../types.js';
import type { RestActionState, RestServerContext } from './types.js';
import { commitTransaction } from './rest-transactions.js';
import { commitTable } from './rest-table-commit.js';
import { renameTable } from './rest-table-admin.js';
import {
  registerView,
  renameView,
  routeViewNamespace,
} from './rest-views.js';
import {
  createOptions,
  jsonResponse,
  namespace,
  noContent,
  page,
  readJson,
  readNamespacePath,
  string,
  stringMap,
} from './rest-protocol.js';
import {
  tableJsonResponse,
} from './rest-table-response.js';
import { runIdempotentMutation } from './rest-idempotency.js';
import { routeFunctions } from './rest-functions.js';
import { signTableRequest } from './rest-sign.js';
import {
  dropTable,
  loadCredentials,
  loadTable,
} from './rest-table-actions.js';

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
  actionState.value = action;
  const result = await context.options.authorize?.({
    request,
    action,
    ...resource,
  });
  if (result === false) {
    throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
  }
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
  if (parts.length === 1 && parts[0] === 'config' && method === 'GET') {
    await authorize(context, request, actionState, 'catalog.read');
    return jsonResponse({
      defaults: context.defaults,
      overrides: {},
      endpoints: context.advertised,
      ...(context.idempotency && {
        'idempotency-key-lifetime': context.idempotency.keyLifetime,
      }),
    });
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
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
  if (parts.length < 2) {
    throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid parent namespace');
    }
    await authorize(context, request, actionState, 'namespace.list', {
      namespace: parent,
    });
    const listed = await context.catalog.listNamespaces(parent, {
      signal: request.signal,
    });
    const result = page(listed, url, context.pageSize);
    return jsonResponse({
      namespaces: result.values,
      ...(result.nextPageToken !== undefined && {
        'next-page-token': result.nextPageToken,
      }),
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
      await context.catalog.createNamespace(target, properties, {
        signal: request.signal,
      });
      return jsonResponse({
        namespace: target,
        properties: await context.catalog.loadNamespace(target),
      });
    });
  }
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
    return jsonResponse({
      namespace: target,
      properties: await context.catalog.loadNamespace(target),
    });
  }
  if (method === 'DELETE') {
    await authorize(context, request, actionState, 'namespace.drop', {
      namespace: target,
    });
    return runIdempotentMutation(context, actionState, async () => {
      if (!(await context.catalog.dropNamespace(target))) {
        throw new IcebergError(
          'CATALOG_NOT_FOUND', 'No such catalog namespace',
        );
      }
      return noContent();
    });
  }
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
    if (
      input.removals !== undefined &&
      (!Array.isArray(input.removals) ||
        input.removals.some((item) => typeof item !== 'string'))
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected namespace property removals',
      );
    }
    const result = await context.catalog.updateNamespaceProperties(target, {
      ...(updates && { updates }),
      ...(input.removals !== undefined && {
        removals: input.removals as string[],
      }),
    });
    return jsonResponse(result);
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
    await authorize(context, request, actionState, 'table.list', {
      namespace: target,
    });
    const listed = await context.catalog.listTables(target, {
      signal: request.signal,
    });
    const result = page(listed, url, context.pageSize);
    return jsonResponse({
      identifiers: result.values.map(({ namespace: ns, name }) => ({
        namespace: ns,
        name,
      })),
      ...(result.nextPageToken !== undefined && {
        'next-page-token': result.nextPageToken,
      }),
    });
  }
  if (method === 'POST') {
    return createTable(context, request, target, actionState);
  }
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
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
  return runIdempotentMutation(context, actionState, async () => {
    if (
      input['stage-create'] !== undefined &&
      typeof input['stage-create'] !== 'boolean'
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected boolean stage-create',
      );
    }
    await context.catalog.loadNamespace(target);
    const created = createOptions(input, context);
    if (input['stage-create'] === true) {
      if (await context.catalog.tableOrViewExists(id)) {
        throw new IcebergError(
          'CATALOG_ALREADY_EXISTS', 'A table or view already exists',
        );
      }
      const metadata = await context.catalog.prepareTableMetadata(
        id, created.schema, created.options,
      );
      return tableJsonResponse(context, request, id, metadata);
    }
    const table = await context.catalog.createTable(id, created.schema, {
      ...created.options,
      signal: request.signal,
    });
    return tableJsonResponse(
      context,
      request,
      id,
      table.metadata as TableMetadata,
      table.metadataLocation,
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
  return runIdempotentMutation(context, actionState, async () => {
    const metadataLocation = string(
      input['metadata-location'], 'metadata location',
    );
    await context.catalog.loadNamespace(target);
    const table = await context.catalog.registerTable(id, metadataLocation);
    return tableJsonResponse(
      context,
      request,
      id,
      table.metadata as TableMetadata,
      table.metadataLocation,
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
    throw new IcebergError('INVALID_ARGUMENT', 'Missing table name');
  }
  if (parts.length === 4 && method === 'GET') {
    return loadTable(context, request, id, actionState, authorize);
  }
  if (parts.length === 4 && method === 'POST') {
    return commitTable(context, request, id, actionState);
  }
  if (parts.length === 4 && method === 'DELETE') {
    return dropTable(context, request, url, id, actionState, authorize);
  }
  if (
    parts.length === 5 && parts[4] === 'credentials' && method === 'GET'
  ) {
    return loadCredentials(context, request, url, id, actionState, authorize);
  }
  if (parts.length === 5 && parts[4] === 'sign' && method === 'POST') {
    return signTableRequest(context, request, id, actionState);
  }
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

