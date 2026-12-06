import type {
  IcebergRestPage,
  IcebergRestPageRequest,
  RestActionState,
  RestServerContext,
} from '../../types.js';
import type { Namespace, TableIdentifier } from '../../../types.js';
import {
  page,
  pageRequest,
  simpleJsonResponse,
} from './protocol.js';
import {
  authorizeListing,
  filterListingByAuthorization,
} from './list-filter.js';

type Awaitable<Value> = Value | Promise<Value>;

interface IcebergRestListingOptions<Item, Output> {
  context: RestServerContext;
  request: Request;
  url: URL;
  actionState: RestActionState;
  listAction: string;
  itemAction: string;
  parent: Namespace;
  responseField: 'namespaces' | 'identifiers';
  listAll: () => Awaitable<readonly Item[]>;
  listPage?: ((
    request: IcebergRestPageRequest,
  ) => Awaitable<IcebergRestPage<Item>>) | undefined;
  itemResource: (item: Item) => {
    namespace: Namespace;
    identifier?: TableIdentifier;
  };
  serialize: (item: Item) => Output;
}

export async function listIcebergResources<Item, Output>(
  options: IcebergRestListingOptions<Item, Output>,
): Promise<Response> {
  let listAllowed: boolean;
  if (
    !options.context.options.authorize &&
    options.context.options.allowUnauthenticated === true
  ) {
    options.actionState.value = options.listAction;
    listAllowed = true;
  } else {
    listAllowed = await authorizeListing(
      options.context,
      options.request,
      options.actionState,
      options.listAction,
      { namespace: options.parent },
    );
  }
  const requestedPage = pageRequest(options.url, options.context.pageSize);
  if (requestedPage && options.listPage) {
    const result = await options.listPage({
      ...requestedPage,
      signal: options.request.signal,
    });
    const values = listAllowed
      ? result.values
      : await filterListingByAuthorization(
        options.context,
        options.request,
        options.actionState,
        options.itemAction,
        result.values,
        options.itemResource,
      );
    return simpleJsonResponse({
      [options.responseField]: values.map((value) =>
        options.serialize(value)
      ),
      'next-page-token': result.nextPageToken,
    });
  }
  const listed = await options.listAll();
  const visible = listAllowed
    ? listed
    : await filterListingByAuthorization(
      options.context,
      options.request,
      options.actionState,
      options.itemAction,
      listed,
      options.itemResource,
    );
  const result = page(visible, options.url, options.context.pageSize);
  return simpleJsonResponse({
    [options.responseField]: result.values.map((value) =>
      options.serialize(value)
    ),
    'next-page-token': result.nextPageToken,
  });
}
