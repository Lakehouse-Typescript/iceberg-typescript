import { IcebergError } from '../../errors.js';
import {
  parseStorageSignRequest,
  parseStorageSignResult,
} from '../rest/signing.js';
import type { TableIdentifier } from '../types.js';
import type { RestActionState, RestServerContext } from './types.js';
import { jsonResponse, readJson } from './rest-protocol.js';

export async function signTableRequest(
  context: RestServerContext,
  request: Request,
  identifier: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  const signStorageRequest = context.options.signStorageRequest;
  if (!signStorageRequest) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', 'Remote storage signing is not configured',
    );
  }

  const action = 'table.sign';
  actionState.value = action;
  const authorized = await context.options.authorize?.({
    request,
    action,
    namespace: identifier.namespace,
    identifier,
  });
  if (authorized === false) {
    throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
  }

  const signingRequest = parseStorageSignRequest(
    await readJson(request, context.maxRequestBytes),
  );
  const table = await context.catalog.loadTable(identifier, {
    signal: request.signal,
  });
  const result = await signStorageRequest({
    request,
    identifier,
    metadata: table.metadata,
    tableLocation: table.directory,
    signingRequest,
  });
  const signed = parseStorageSignResult(result);
  const cacheControl = result.cacheControl ?? 'no-cache';
  if (cacheControl !== 'private' && cacheControl !== 'no-cache') {
    throw new IcebergError(
      'INVALID_RESPONSE', 'Invalid remote signing cache control',
    );
  }
  return jsonResponse(
    { uri: signed.uri, headers: signed.headers },
    200,
    { 'cache-control': cacheControl },
  );
}
