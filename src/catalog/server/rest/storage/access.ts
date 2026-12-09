import { catalogError } from '../../../errors.js';
import type { TableIdentifier } from '../../../types.js';
import type {
  IcebergRestStorageAccess,
  RestActionState,
  RestTableAccessContext,
} from '../../types.js';
import {
  authorizeRestRequest,
  checkRestAuthorization,
} from '../transport/protocol.js';

export async function authorizeStorageAccess(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
): Promise<IcebergRestStorageAccess> {
  const resource = {
    namespace: identifier.namespace,
    identifier,
  };
  if (await checkRestAuthorization(
    context, request, actionState, 'table.data.write', resource,
  )) {
    return 'read-write';
  }
  if (await checkRestAuthorization(
    context, request, actionState, 'table.data.read', resource,
  )) {
    return 'read-only';
  }
  throw catalogError('ACCESS_DENIED', 'Catalog data access denied');
}

export async function authorizeStorageWrite(
  context: RestTableAccessContext,
  request: Request,
  actionState: RestActionState,
  identifier: TableIdentifier,
): Promise<void> {
  await authorizeRestRequest(
    context,
    request,
    actionState,
    'table.data.write',
    { namespace: identifier.namespace, identifier },
  );
}
