import { catalogCommitConflictError } from '../../../errors.js';
import type { TableIdentifier } from '../../../types.js';
import { purgeMetastoreTable } from '../../maintenance/purge.js';
import type { TablePurgeOptions } from '../../maintenance/purge.js';
import { removeSQLiteTableResourceGrants } from './resource-grants.js';
import { SQLiteCatalogTransactions } from './transactions.js';

export class SQLiteCatalogTablePurging extends SQLiteCatalogTransactions {
  protected async purgeTable(
    id: TableIdentifier,
    options: TablePurgeOptions,
  ): Promise<boolean> {
    const key = this.objectKey(id);
    const location = this.readPointer(key, 'table');
    if (!location) {
      return false;
    }
    if (
      typeof options === 'object' &&
      options.expectedMetadataLocation !== undefined &&
      options.expectedMetadataLocation !== location
    ) {
      throw catalogCommitConflictError(
        'Table metadata changed before purge',
      );
    }
    return purgeMetastoreTable(this.io, location, options, (references) =>
      this.withTransaction(() => {
        const changed = this.db
          .prepare(
            'DELETE FROM iceberg_tables WHERE catalog_name = ? AND ' +
              'table_namespace = ? AND table_name = ?' +
              ' AND metadata_location = ?' +
              this.objectFilter('table'),
          )
          .run(...key, location).changes;
        if (!changed) {
          throw catalogCommitConflictError(
            'Table metadata changed before purge',
          );
        }
        removeSQLiteTableResourceGrants(
          this.db, this.name, id, options.removeResourceGrants,
        );
        if (!references) {
          return false;
        }
        const metadata = references();
        const pointers = this.db
          .prepare(
            'SELECT metadata_location, previous_metadata_location FROM ' +
              'iceberg_tables',
          )
          .all();
        return metadata.shares(pointers);
      }),
      {
        warehouse: this.warehouse,
        finish: (filesRemoved) => {
          if (filesRemoved) {
            this.withTransaction(() => this.deleteTableLocation(key));
          }
        },
        assertNoReservedLocationOverlap: (locations) =>
          this.assertNoOverlappingReservedLocations(key, locations),
      },
    );
  }
}
