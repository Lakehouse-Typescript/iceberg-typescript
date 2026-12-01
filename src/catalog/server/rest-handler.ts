import type {
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  RestActionState,
} from './types.js';
import {
  createRestServerContext,
  errorResponse,
  parseRequestPath,
} from './rest-protocol.js';
import { dispatchRestRequest } from './rest-routes.js';
import { prepareIdempotency } from './rest-idempotency.js';

export type {
  IcebergRestAuthorizationContext,
  IcebergRestIdempotencyStore,
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  IcebergRestStorageSignContext,
} from './types.js';

export function createIcebergRestHandler(
  catalog: IcebergRestServerCatalog,
  options: IcebergRestServerOptions = {},
): (request: Request) => Promise<Response> {
  const context = createRestServerContext(catalog, options);
  return async (request) => {
    const actionState: RestActionState = { value: 'catalog.read' };
    try {
      const prepared = await prepareIdempotency(context, request);
      if (prepared.idempotency) {
        actionState.idempotency = prepared.idempotency;
      }
      const { url, method, parts } = parseRequestPath(
        context,
        prepared.request,
      );
      return await dispatchRestRequest(
        context,
        prepared.request,
        url,
        method,
        parts,
        actionState,
      );
    } catch (error) {
      return errorResponse(error, actionState.value);
    }
  };
}
