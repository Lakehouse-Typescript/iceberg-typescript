import { catalogError } from '../../errors.js';
import {
  defaultCatalogChangeEventPageSize,
} from '../../sql/events/events.js';
import type { CatalogChangeEvent } from '../../sql/events/events.js';
import type {
  IcebergRestManagementHandlerOptions,
  ManagementAction,
} from './types.js';
import {
  jsonResponse,
  pathComponent,
} from './wire.js';
import {
  authorizeWarehouse,
  loadWarehouseCatalog,
  requireWarehouse,
} from './warehouse.js';
import { parseManagementPageSize } from './page-size.js';

export async function routeCatalogChangeEvents(
  options: IcebergRestManagementHandlerOptions,
  request: Request,
  method: string,
  parts: string[],
  setAction: (action: ManagementAction) => void,
): Promise<Response | undefined> {
  if (
    parts[0] !== 'warehouse' || parts[2] !== 'change-events' ||
    parts.length !== 3 || method !== 'GET'
  ) {
    return;
  }
  setAction('catalog-change.list');
  const warehouse = await requireWarehouse(
    options.registry,
    pathComponent(parts, 1),
  );
  await authorizeWarehouse(
    options, request, 'catalog-change.list', warehouse,
  );
  const catalog = await loadWarehouseCatalog(options, warehouse);
  if (!catalog.listCatalogChangeEventsPage) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Catalog change events are not available',
    );
  }
  const url = new URL(request.url);
  const pageSize = parseManagementPageSize(
    url.searchParams.get('pageSize'),
    'Invalid catalog change event page size',
    defaultCatalogChangeEventPageSize,
  );
  const page = await catalog.listCatalogChangeEventsPage({
    pageToken: url.searchParams.get('pageToken') ?? '',
    pageSize,
    signal: request.signal,
  });
  return jsonResponse({
    events: page.values.map(catalogChangeEventJson),
    'next-page-token': page.nextPageToken,
  });
}

function catalogChangeEventJson(
  event: CatalogChangeEvent,
): Record<string, unknown> {
  return {
    'event-id': event.id,
    'occurred-at': new Date(event.occurredAt).toISOString(),
    type: event.type,
    identifier: event.identifier,
    ...(event.previousIdentifier !== undefined && {
      'previous-identifier': event.previousIdentifier,
    }),
    ...(event.metadataLocation !== undefined && {
      'metadata-location': event.metadataLocation,
    }),
    ...(event.previousMetadataLocation !== undefined && {
      'previous-metadata-location': event.previousMetadataLocation,
    }),
    ...(event.principal !== undefined && {
      principal: { id: event.principal.id },
    }),
    ...(event.request !== undefined && {
      request: {
        id: event.request.id,
        method: event.request.method,
        path: event.request.path,
      },
    }),
  };
}
