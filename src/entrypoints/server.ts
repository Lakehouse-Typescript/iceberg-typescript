/** @module iceberg-typescript/server */

export {
  createIcebergRestHandler,
} from '../catalog/server/rest-handler.js';
export type {
  IcebergRestAuthorizationContext,
  IcebergRestIdempotencyStore,
  IcebergRestServerCatalog,
  IcebergRestServerOptions,
  IcebergRestStorageSignContext,
} from '../catalog/server/rest-handler.js';
export type {
  RestStorageSignRequest,
  RestStorageSignResult,
} from '../catalog/rest/signing.js';
export type {
  MetastoreTableMetadataChange,
  MetastoreViewMetadataChange,
} from '../catalog/sql/types.js';
