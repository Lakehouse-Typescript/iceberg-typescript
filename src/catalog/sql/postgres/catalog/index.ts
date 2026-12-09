import { catalogError } from '../../../errors.js';
import { metastoreDirectory } from '../../locations/location.js';
import type { PostgreSQLCatalogOptions, PostgreSQLPool } from '../database.js';
import { PostgreSQLCatalogTaskQueue } from '../tasks/queue.js';
import type { CatalogMaintenanceWorkerCatalog } from
  '../../../../maintenance/catalog/worker.js';
import type {
  Catalog,
  SupportsNamespaces,
  ViewCatalog,
} from '../../../api.js';
import type { LocalTable } from '../../../../table/local-table.js';

export { PostgreSQLTransactionUnknownError } from '../database.js';
export type {
  PostgreSQLClient,
  PostgreSQLPool,
  PostgreSQLCatalogOptions,
  PostgreSQLCreateTableOptions,
  PostgreSQLViewResponse,
  PostgreSQLViewCommitOptions,
  PostgreSQLTransaction,
} from '../database.js';

/** Iceberg catalog backed by PostgreSQL. */
export class PostgreSQLCatalog extends PostgreSQLCatalogTaskQueue
  implements
    Catalog<LocalTable>,
    SupportsNamespaces,
    ViewCatalog,
    CatalogMaintenanceWorkerCatalog
{
  readonly supportsAtomicResourceGrantMutations = true;

  static async open(
    pool: PostgreSQLPool,
    options: PostgreSQLCatalogOptions,
  ): Promise<PostgreSQLCatalog> {
    const name = options.name ?? 'iceberg';
    if (typeof name !== 'string' || !name.trim() || name.includes('\0')) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Invalid PostgreSQL catalog name',
      );
    }
    const warehouse = metastoreDirectory(
      options.warehouse,
      options.fileIO !== undefined,
    );
    const { initializePostgreSQLCatalogSchema } =
      await import('./schema.js');
    const schema = await initializePostgreSQLCatalogSchema(pool, name, options);
    const catalog = new PostgreSQLCatalog(
      pool,
      name,
      warehouse,
      options.strictNamespaces ?? false,
      schema.typedRecords,
      options.fileIO,
    );
    catalog.crossNamespaceRegistration =
      options.allowCrossNamespaceRegistration === true;
    catalog.managesMetadataCleanup = schema.managesMetadataCleanup;
    catalog.automaticallyDrainsMetadataCleanup =
      schema.automaticallyDrainsMetadataCleanup;
    return catalog;
  }
}
