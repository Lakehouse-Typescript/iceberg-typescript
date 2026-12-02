import { catalogError } from '../errors.js';
import type {
  IcebergCatalogRegistry,
  IcebergCatalogWarehouse,
} from '../sql/registry.js';
import { createIcebergRestHandler } from './rest-handler.js';
import { issueOAuthToken } from './oauth-tokens.js';
import {
  decodePathPart,
  errorResponse,
  normalizedBasePath,
} from './rest-protocol.js';
import type {
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
} from './types.js';

type Awaitable<Value> = Value | Promise<Value>;

export interface IcebergRestWarehouseHandlerOptions {
  registry: Pick<IcebergCatalogRegistry, 'getWarehouse' | 'resolveWarehouse'>;
  /** Return a reusable catalog instance for this warehouse. */
  loadCatalog: (
    warehouse: IcebergCatalogWarehouse,
  ) => Awaitable<IcebergRestServerCatalog>;
  /** Add warehouse-specific authorization, storage, and defaults. */
  serverOptionsForWarehouse?: (
    warehouse: IcebergCatalogWarehouse,
    request: Request,
  ) => Awaitable<
    Omit<IcebergRestServerOptions, 'issueOAuthToken'> | undefined
  >;
  /** Used when a config request omits its optional warehouse parameter. */
  defaultWarehouse?: string;
  serverOptions?: IcebergRestServerOptions;
}

/**
 * Routes Iceberg REST requests to SQL-backed warehouse catalogs. Clients pick
 * a warehouse on GET /config; the returned prefix routes subsequent requests.
 */
export function createIcebergRestWarehouseHandler(
  options: IcebergRestWarehouseHandlerOptions,
): (request: Request) => Promise<Response> {
  if (
    !options || typeof options !== 'object' ||
    !options.registry || typeof options.loadCatalog !== 'function'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid REST warehouse handler configuration',
    );
  }
  const basePath = normalizedBasePath(options.serverOptions?.basePath);
  return async (request) => {
    try {
      const { parts, url } = requestPath(basePath, request);
      const issueToken = options.serverOptions?.issueOAuthToken;
      if (
        issueToken && request.method.toUpperCase() === 'POST' &&
        parts.length === 2 && parts[0] === 'oauth' &&
        parts[1] === 'tokens'
      ) {
        return await issueOAuthToken(issueToken, request);
      }
      const warehouse = await resolveRequestWarehouse(
        options,
        request,
        url,
        parts,
      );
      if (!warehouse || warehouse.status !== 'active') {
        throw catalogError(
          'CATALOG_NOT_FOUND', 'Warehouse not found',
        );
      }
      const catalog = await options.loadCatalog(warehouse);
      const warehouseOptions = await options.serverOptionsForWarehouse?.(
        warehouse,
        request,
      );
      const mergedOptions = mergeServerOptions(
        options.serverOptions,
        warehouseOptions,
        basePath,
        warehouse.id,
      );
      return await createIcebergRestHandler(catalog, mergedOptions)(request);
    } catch (error) {
      return errorResponse(error, 'catalog.read');
    }
  };
}

async function resolveRequestWarehouse(
  options: IcebergRestWarehouseHandlerOptions,
  request: Request,
  url: URL,
  parts: string[],
): Promise<IcebergCatalogWarehouse | undefined> {
  if (
    request.method.toUpperCase() === 'GET' &&
    parts.length === 1 &&
    parts[0] === 'config'
  ) {
    const references = url.searchParams.getAll('warehouse');
    if (references.length > 1) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Warehouse parameter must be provided once',
      );
    }
    const reference = references[0] ?? options.defaultWarehouse;
    return options.registry.resolveWarehouse(reference);
  }
  const id = parts[0];
  if (!id) {
    throw catalogError('CATALOG_NOT_FOUND', 'Warehouse route not found');
  }
  return options.registry.getWarehouse(id);
}

function requestPath(
  basePath: string,
  request: Request,
): { parts: string[]; url: URL } {
  const url = new URL(request.url);
  const rawPath = url.pathname;
  if (rawPath !== basePath && !rawPath.startsWith(basePath + '/')) {
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  const remainder = rawPath.slice(basePath.length).replace(/^\/+|\/+$/gu, '');
  const parts = remainder ? remainder.split('/').map(decodePathPart) : [];
  if (
    !(
      request.method.toUpperCase() === 'GET' &&
      parts.length === 1 &&
      parts[0] === 'config'
    ) &&
    parts.length === 0
  ) {
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  return { parts, url };
}

function mergeServerOptions(
  base: IcebergRestServerOptions | undefined,
  warehouse: Omit<IcebergRestServerOptions, 'issueOAuthToken'> | undefined,
  basePath: string,
  warehouseId: string,
): IcebergRestServerOptions {
  const options = { ...base, ...warehouse };
  const idempotency = options.idempotency;
  return {
    ...options,
    basePath,
    prefix: warehouseId,
    ...(idempotency && {
      idempotency: {
        ...idempotency,
        scope: idempotency.scope ?? warehouseId,
      },
    }),
  };
}
