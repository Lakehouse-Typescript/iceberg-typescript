import { catalogError } from '../errors.js';
import {
  RestCatalog,
  type RestCatalogConnectOptions,
} from './catalog.js';

/** Headers supplied by a Databricks SDK credential provider. */
export interface DatabricksCredentials {
  authHeaders(): Promise<readonly { key: string; value: string }[]>;
}

/** Options for connecting to a Databricks Unity Catalog Iceberg endpoint. */
export type UnityCatalogConnectOptions = Omit<
  RestCatalogConnectOptions,
  'token' | 'oauth2' | 'warehouse'
> & {
  workspaceUrl: string | URL;
  catalog: string;
  credentials: DatabricksCredentials;
};

function requestUrl(input: RequestInfo | URL, origin: string): URL {
  if (input instanceof Request) {
    return new URL(input.url);
  }
  return new URL(input.toString(), origin);
}

async function authenticatedFetch(
  input: RequestInfo | URL,
  init: RequestInit | undefined,
  credentials: DatabricksCredentials,
  fetcher: typeof fetch,
  origin: string,
): Promise<Response> {
  if (requestUrl(input, origin).origin !== origin) {
    return fetcher(input, init);
  }

  const headers = new Headers(input instanceof Request ? input.headers : []);
  new Headers(init?.headers).forEach((value, key) => headers.set(key, value));
  let hasAuthorization = false;
  for (const { key, value } of await credentials.authHeaders()) {
    headers.set(key, value);
    hasAuthorization ||= key.toLowerCase() === 'authorization';
  }
  if (!hasAuthorization) {
    throw catalogError(
      'AUTHENTICATION_FAILED',
      'Databricks credentials did not provide an Authorization header',
    );
  }
  return fetcher(input, { ...init, headers });
}

/** Connects the Iceberg REST client to Databricks Unity Catalog. */
export class UnityCatalog {
  private constructor() {}

  static connect(options: UnityCatalogConnectOptions): Promise<RestCatalog> {
    const {
      workspaceUrl,
      catalog,
      credentials,
      fetch: configuredFetch,
      ...rest
    } = options;
    if (!catalog.trim()) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Databricks Unity Catalog needs a catalog name',
      );
    }
    const endpoint = new URL(
      '/api/2.1/unity-catalog/iceberg-rest',
      workspaceUrl,
    );
    const fetcher = configuredFetch ?? fetch;
    return RestCatalog.connect(endpoint, {
      ...rest,
      warehouse: catalog,
      fetch: (input, init) => authenticatedFetch(
        input,
        init,
        credentials,
        fetcher,
        endpoint.origin,
      ),
    });
  }
}
