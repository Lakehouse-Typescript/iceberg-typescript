/** @module iceberg-typescript/basin */

import { RestCatalog } from '../catalog/rest/catalog.js';
import type { BasinCatalogOptions } from '../catalog/rest/providers/basin.js';

export type { BasinCatalogOptions } from '../catalog/rest/providers/basin.js';
export type { R2EndpointOptions } from '../io/r2/file-io.js';

/** Connect to Basin Catalog and use vended credentials for R2 storage. */
export async function connectBasinCatalog(
  options: BasinCatalogOptions,
): Promise<RestCatalog> {
  const { basinConnection } =
    await import('../catalog/rest/providers/basin.js');
  const { endpoint, settings } = basinConnection(options);
  return RestCatalog.connect(endpoint, settings);
}
