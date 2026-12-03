import { catalogError } from '../../../errors.js';
import type {
  IcebergRestAuthorizationContext,
  RestActionState,
  RestServerContext,
} from '../../types.js';
import { checkRestAuthorization } from './protocol.js';

type Resource = Pick<
  IcebergRestAuthorizationContext,
  'namespace' | 'identifier'
>;

async function checkAuthorization(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource: Resource,
): Promise<boolean> {
  return checkRestAuthorization(
    context, request, actionState, action, resource,
  );
}

export async function authorizeListing(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource: Resource,
): Promise<boolean> {
  const allowed = await checkAuthorization(
    context,
    request,
    actionState,
    action,
    resource,
  );
  if (allowed) {
    return true;
  }
  if (context.options.filterUnauthorizedListings) {
    return false;
  }
  throw catalogError('ACCESS_DENIED', 'Catalog access denied');
}

export async function filterListingByAuthorization<Item>(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  items: readonly Item[],
  resourceFor: (item: Item) => Resource,
): Promise<Item[]> {
  const visible: Item[] = [];
  for (const item of items) {
    if (
      await checkAuthorization(
        context,
        request,
        actionState,
        action,
        resourceFor(item),
      )
    ) {
      visible.push(item);
    }
  }
  return visible;
}
