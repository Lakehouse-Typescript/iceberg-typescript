import { IcebergError } from '../../../errors.js';
import { r2Settings } from '../../../io/r2/file-io.js';
import type { R2EndpointOptions } from '../../../io/r2/file-io.js';
import type { RestCatalogOptions } from '../types.js';

export type BasinCatalogOptions = R2EndpointOptions &
  Omit<
    RestCatalogOptions,
    'warehouse' | 'token' | 'oauth2' | 's3' | 'gcs' | 'azure' | 'remoteSigner'
  > & {
    endpoint: string | URL;
    warehouse: string;
    token: NonNullable<RestCatalogOptions['token']>;
  };

export function basinConnection(input: BasinCatalogOptions): {
  endpoint: string | URL;
  settings: RestCatalogOptions;
} {
  const {
    endpoint,
    accountId: _accountId,
    s3Endpoint: _s3Endpoint,
    token,
    warehouse,
    ...options
  } = input;
  if (typeof warehouse !== 'string' || !warehouse.trim()) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'A Basin Catalog warehouse is required',
    );
  }
  if (
    typeof token !== 'function' &&
    (typeof token !== 'string' || !token.trim())
  ) {
    throw new IcebergError(
      'AUTHENTICATION_FAILED',
      'A Basin Catalog API token is required',
    );
  }
  const storage = r2Settings(input);
  const headers = new Headers(options.headers);
  headers.set('x-iceberg-access-delegation', 'vended-credentials');
  const settings: RestCatalogOptions = {
    ...options,
    headers,
    token,
    warehouse,
    s3: { ...storage, remoteSigning: false, conditionalDelete: false },
  };
  return { endpoint, settings };
}
