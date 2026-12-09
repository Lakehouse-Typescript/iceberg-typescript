import type { RestActionState, RestServerContext } from '../../types.js';
import {
  authorizeRestRequest,
  identifier,
  noContent,
  readJson,
} from '../transport/protocol.js';
import { runIdempotentMutation } from '../transport/idempotency.js';
import { catalogHandlesGrantMutations } from '../transport/grants.js';

export async function renameTable(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  const from = identifier(input.source, context.separator);
  const to = identifier(input.destination, context.separator);
  await authorizeRestRequest(context, request, actionState, 'table.rename', {
    namespace: from.namespace,
    identifier: from,
  });
  if (
    from.name !== to.name ||
    from.namespace.length !== to.namespace.length ||
    from.namespace.some((part, index) => part !== to.namespace[index])
  ) {
    await authorizeRestRequest(
      context, request, actionState, 'table.rename', {
        namespace: to.namespace,
        identifier: to,
      },
    );
  }
  return runIdempotentMutation(context, actionState, async () => {
    const grantsHandledByCatalog = catalogHandlesGrantMutations(context);
    await context.catalog.renameTable(from, to, {
      moveResourceGrants: grantsHandledByCatalog,
    });
    if (!grantsHandledByCatalog) {
      await context.options.authorize?.renameResourceGrants?.(
        { type: 'table', identifier: from },
        { type: 'table', identifier: to },
      );
    }
    return noContent();
  });
}
