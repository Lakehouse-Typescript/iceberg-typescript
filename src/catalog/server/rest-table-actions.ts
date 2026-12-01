import { IcebergError } from '../../errors.js';
import type { TableMetadata } from '../../metadata/types.js';
import type { Namespace, TableIdentifier } from '../types.js';
import { runIdempotentMutation } from './rest-idempotency.js';
import { jsonResponse, noContent } from './rest-protocol.js';
import {
  loadVendedCredentials,
  tableJsonResponse,
} from './rest-table-response.js';
import type { RestActionState, RestServerContext } from './types.js';

type NamespaceAccess = {
  namespace?: Namespace;
  identifier?: TableIdentifier;
};

type Authorize = (
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource?: NamespaceAccess,
) => Promise<void>;

export async function loadTable(
  context: RestServerContext,
  request: Request,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.read', {
    namespace: id.namespace,
    identifier: id,
  });
  const table = await context.catalog.loadTable(id, {
    signal: request.signal,
  });
  return tableJsonResponse(
    context,
    request,
    id,
    table.metadata as TableMetadata,
    table.metadataLocation,
  );
}

export async function dropTable(
  context: RestServerContext,
  request: Request,
  url: URL,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.drop', {
    namespace: id.namespace,
    identifier: id,
  });
  return runIdempotentMutation(context, actionState, async () => {
    const purgeValue = url.searchParams.get('purgeRequested') ?? 'false';
    if (purgeValue !== 'true' && purgeValue !== 'false') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid purgeRequested value',
      );
    }
    if (!(await context.catalog.dropTable(id, purgeValue === 'true'))) {
      throw new IcebergError('CATALOG_NOT_FOUND', 'No such catalog table');
    }
    return noContent();
  });
}

export async function loadCredentials(
  context: RestServerContext,
  request: Request,
  url: URL,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.credentials.read', {
    namespace: id.namespace,
    identifier: id,
  });
  const table = await context.catalog.loadTable(id, {
    signal: request.signal,
  });
  const planId = url.searchParams.get('planId');
  const credentials = await loadVendedCredentials(
    context,
    request,
    id,
    table.metadata as TableMetadata,
    planId ?? undefined,
  );
  return jsonResponse({ 'storage-credentials': credentials });
}
