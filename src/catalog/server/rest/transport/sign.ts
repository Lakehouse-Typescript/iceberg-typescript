import { catalogError } from '../../../errors.js';
import {
  parseStorageSignRequest,
  parseStorageSignResult,
} from '../../../rest/signing.js';
import type { TableIdentifier } from '../../../types.js';
import type { RestActionState, RestTableAccessContext } from '../../types.js';
import {
  authorizeRestRequest,
  jsonResponse,
  readJson,
} from './protocol.js';
import {
  authorizeStorageAccess,
  authorizeStorageWrite,
} from '../storage/access.js';
import {
  assertNoRestrictedReadStorageAccess,
  loadTableReadRestrictions,
} from '../table/response.js';

export async function signTableRequest(
  context: RestTableAccessContext,
  request: Request,
  identifier: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  const signStorageRequest = context.options.signStorageRequest;
  if (!signStorageRequest) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Remote storage signing is not configured',
    );
  }

  await authorizeRestRequest(context, request, actionState, 'table.sign', {
    namespace: identifier.namespace,
    identifier,
  });

  const signingRequest = parseStorageSignRequest(
    await readJson(request, context.maxRequestBytes),
  );
  if (signingRequest.method === 'GET' || signingRequest.method === 'HEAD') {
    await authorizeStorageAccess(context, request, actionState, identifier);
  } else {
    await authorizeStorageWrite(context, request, actionState, identifier);
  }
  const table = await context.catalog.loadTable(identifier, {
    signal: request.signal,
  });
  if (signingRequest.method === 'GET' || signingRequest.method === 'HEAD') {
    const readRestrictions = await loadTableReadRestrictions(
      context, request, identifier, table.metadata,
    );
    assertNoRestrictedReadStorageAccess(readRestrictions);
  }
  const result = await signStorageRequest({
    request,
    identifier,
    metadata: table.metadata,
    tableLocation: table.directory ?? table.metadata.location,
    signingRequest,
  });
  const signed = parseStorageSignResult(result);
  const cacheControl = result.cacheControl ?? 'no-cache';
  if (cacheControl !== 'private' && cacheControl !== 'no-cache') {
    throw catalogError(
      'INVALID_RESPONSE', 'Invalid remote signing cache control',
    );
  }
  return jsonResponse(
    { uri: signed.uri, headers: signed.headers },
    200,
    { 'cache-control': cacheControl },
  );
}
