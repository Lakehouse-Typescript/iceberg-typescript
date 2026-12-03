import { catalogError } from '../../../errors.js';
import type { Namespace, TableIdentifier } from '../../../types.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import {
  authorizeRestRequest,
  jsonResponse,
} from './protocol.js';
import { listIcebergResources } from './listings.js';

async function authorize(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  namespace: Namespace,
  identifier?: TableIdentifier,
): Promise<void> {
  await authorizeRestRequest(context, request, actionState, action, {
    namespace,
    ...(identifier && { identifier }),
  });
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
    const listFunctionsPage = context.catalog.listFunctionsPage?.bind(
      context.catalog,
    );
    return listIcebergResources<TableIdentifier, string[]>({
      context,
      request,
      url,
      actionState,
      listAction: 'function.list',
      itemAction: 'function.read',
      parent: namespace,
      responseField: 'identifiers',
      listAll: () => context.catalog.listFunctions(namespace),
      listPage: listFunctionsPage
        ? (options) => listFunctionsPage(namespace, options)
        : undefined,
      itemResource: (identifier) => ({
        namespace: identifier.namespace,
        identifier,
      }),
      serialize: ({ namespace: ns, name }) => [...ns, name],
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
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}
