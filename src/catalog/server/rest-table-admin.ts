import { IcebergError } from '../../errors.js';
import type { RestActionState, RestServerContext } from './types.js';
import {
  identifier,
  noContent,
  readJson,
} from './rest-protocol.js';
import { runIdempotentMutation } from './rest-idempotency.js';

export async function renameTable(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
): Promise<Response> {
  actionState.value = 'table.rename';
  const input = await readJson(request, context.maxRequestBytes);
  const from = identifier(input.source, context.separator);
  const to = identifier(input.destination, context.separator);
  const allowed = await context.options.authorize?.({
    request,
    action: actionState.value,
    namespace: from.namespace,
    identifier: from,
  });
  if (allowed === false) {
    throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
  }
  if (
    from.name !== to.name ||
    from.namespace.length !== to.namespace.length ||
    from.namespace.some((part, index) => part !== to.namespace[index])
  ) {
    const destinationAllowed = await context.options.authorize?.({
      request,
      action: actionState.value,
      namespace: to.namespace,
      identifier: to,
    });
    if (destinationAllowed === false) {
      throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
    }
  }
  return runIdempotentMutation(context, actionState, async () => {
    await context.catalog.renameTable(from, to);
    return noContent();
  });
}
