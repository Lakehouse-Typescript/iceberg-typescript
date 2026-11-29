/** @module iceberg-typescript/glue */

import { catalogRequestSigner, RestCatalog } from '../catalog/rest/catalog.js';
import type { SignedRestCatalogOptions } from '../catalog/rest/catalog.js';
import type { GlueCatalogOptions } from '../catalog/rest/providers/glue.js';

export type { GlueCatalogOptions } from '../catalog/rest/providers/glue.js';

/** Connect to AWS Glue using SigV4 and the configured AWS credentials. */
export async function connectGlueCatalog(
  options: GlueCatalogOptions,
): Promise<RestCatalog> {
  const { glueConnection } = await import('../catalog/rest/providers/glue.js');
  const { endpoint, settings, sign } = glueConnection(options);
  const signed: SignedRestCatalogOptions = {
    ...settings,
    [catalogRequestSigner]: sign,
  };
  return RestCatalog.connect(endpoint, signed);
}
