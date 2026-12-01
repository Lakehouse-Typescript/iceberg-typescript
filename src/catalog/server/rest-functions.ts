import { IcebergError } from '../../errors.js';
import type { Namespace, TableIdentifier } from '../types.js';
import type { RestActionState, RestServerContext } from './types.js';
import {
  jsonResponse,
  page,
} from './rest-protocol.js';

async function authorize(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  namespace: Namespace,
  identifier?: TableIdentifier,
): Promise<void> {
  actionState.value = action;
  const result = await context.options.authorize?.({
    request,
    action,
    namespace,
    ...(identifier && { identifier }),
  });
  if (result === false) {
    throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
  }
}

export async function routeFunctions(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  namespace: Namespace,
  segments: string[],
  actionState: RestActionState,
): Promise<Response> {
  if (segments.length === 1 && method === 'GET') {
    await authorize(
      context, request, actionState, 'function.list', namespace,
    );
    const listed = await context.catalog.listFunctions(namespace);
    const result = page(listed, url, context.pageSize);
    return jsonResponse({
      identifiers: result.values.map((identifier) => [
        ...identifier.namespace,
        identifier.name,
      ]),
      ...(result.nextPageToken !== undefined && {
        'next-page-token': result.nextPageToken,
      }),
    });
  }
  if (segments.length === 2 && segments[1] && method === 'GET') {
    const identifier = { namespace, name: segments[1] };
    await authorize(
      context,
      request,
      actionState,
      'function.read',
      namespace,
      identifier,
    );
    const loaded = await context.catalog.loadFunction(identifier);
    return jsonResponse({
      metadata: loaded.metadata,
      'metadata-location': loaded.metadataLocation,
    });
  }
  throw new IcebergError('CATALOG_NOT_FOUND', 'No REST endpoint');
}
