import { IcebergError } from '../../../errors.js';
import { metastoreDirectory } from '../location.js';
import type { PostgreSQLCatalogOptions, PostgreSQLPool } from './common.js';
import { PostgreSQLCatalogObjects } from './catalog-objects.js';
import { initializePostgreSQLCatalogSchema } from './catalog-schema.js';

export { PostgreSQLTransactionUnknownError } from './common.js';
export type {
  PostgreSQLClient,
  PostgreSQLPool,
  PostgreSQLCatalogOptions,
  PostgreSQLCreateTableOptions,
  PostgreSQLViewResponse,
  PostgreSQLViewCommitOptions,
  PostgreSQLTransaction,
} from './common.js';

export class PostgreSQLCatalog extends PostgreSQLCatalogObjects {
  static async open(
    pool: PostgreSQLPool,
    options: PostgreSQLCatalogOptions,
  ): Promise<PostgreSQLCatalog> {
    const name = options.name ?? 'iceberg';
    if (typeof name !== 'string' || !name.trim() || name.includes('\0')) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid PostgreSQL catalog name',
      );
    }
    const warehouse = metastoreDirectory(
      options.warehouse,
      options.fileIO !== undefined,
    );
    const schema = await initializePostgreSQLCatalogSchema(
      pool,
      name,
      options,
    );
    const catalog = new PostgreSQLCatalog(
      pool,
      name,
      warehouse,
      options.strictNamespaces ?? false,
      schema.typedRecords,
      options.fileIO,
    );
    catalog.managesMetadataCleanup = schema.managesMetadataCleanup;
    return catalog;
  }
}
