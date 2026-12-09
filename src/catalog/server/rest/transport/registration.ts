import { catalogError } from '../../../errors.js';
import type { Namespace } from '../../../types.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import {
  authorizeVendedCredentialAccess, tableJsonResponse,
} from '../table/response.js';
import { runIdempotentMutation } from './idempotency.js';
import { authorizeRestRequest, readJson, string } from './protocol.js';

export async function registerTable(
  context: RestServerContext,
  request: Request,
  target: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  if (input.overwrite !== undefined && typeof input.overwrite !== 'boolean') {
    throw catalogError('INVALID_ARGUMENT', 'overwrite must be a boolean');
  }
  const id = {
    namespace: target,
    name: string(input.name, 'table name'),
  };
  await authorizeRestRequest(context, request, actionState, 'table.create', {
    namespace: target,
    identifier: id,
  });
  if (input.overwrite === true) {
    await authorizeRestRequest(context, request, actionState, 'table.drop', {
      namespace: target,
      identifier: id,
    });
  }
  const credentialAccess = await authorizeVendedCredentialAccess(
    context, request, actionState, id,
  );
  return runIdempotentMutation(context, actionState, async () => {
    const metadataLocation = string(
      input['metadata-location'], 'metadata location',
    );
    await context.catalog.loadNamespace(target);
    const table = await context.catalog.registerTable(id, metadataLocation, {
      signal: request.signal,
      overwrite: input.overwrite === true,
      authorizeRecovery: (source) => authorizeRestRequest(
        context, request, actionState, 'table.unregister', {
          namespace: source.namespace,
          identifier: source,
        },
      ),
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
