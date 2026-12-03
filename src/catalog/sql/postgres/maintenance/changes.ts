import {
  maintenanceChangeId,
  maintenanceChangePage,
  validateMaintenanceChangePageOptions,
} from '../../maintenance/changes.js';
import {
  catalogChangeEventPage,
  catalogChangeEventScope,
  decodeCatalogChangeEventCursor,
  validateCatalogChangeEventPageOptions,
} from '../../events/events.js';
import type {
  CatalogMaintenanceChangePage,
  CatalogMaintenanceChangePageOptions,
  CatalogMaintenanceChangeStore,
} from '../../maintenance/changes.js';
import type {
  CatalogChangeEventPage,
  CatalogChangeEventPageOptions,
  CatalogChangeEventStore,
} from '../../events/events.js';
import { transaction } from '../database.js';
import { PostgreSQLCatalogObjects } from '../catalog/objects.js';

export class PostgreSQLCatalogMaintenanceChanges extends
  PostgreSQLCatalogObjects
  implements CatalogMaintenanceChangeStore, CatalogChangeEventStore
{
  async listMaintenanceChangesPage(
    options: CatalogMaintenanceChangePageOptions,
  ): Promise<CatalogMaintenanceChangePage> {
    validateMaintenanceChangePageOptions(options);
    const { rows } = await this.pool.query(
      'SELECT change_id, change_type, table_namespace, table_name, ' +
        'scope_json FROM iceberg_catalog_maintenance_changes WHERE ' +
        'catalog_name = $1 AND change_id > $2 ORDER BY change_id LIMIT $3',
      [this.name, options.afterChangeId, options.pageSize + 1],
    );
    return maintenanceChangePage(rows, options.pageSize);
  }

  async markMaintenanceChangesProcessed(
    changeIds: readonly number[],
  ): Promise<void> {
    const validated = changeIds.map(maintenanceChangeId);
    if (!validated.length) {
      return;
    }
    await transaction(this.pool, async (client) => {
      await client.query(
        'DELETE FROM iceberg_catalog_maintenance_changes WHERE ' +
          'catalog_name = $1 AND change_id = ANY($2::bigint[])',
        [this.name, validated],
      );
    });
  }

  async listCatalogChangeEventsPage(
    options: CatalogChangeEventPageOptions,
  ): Promise<CatalogChangeEventPage> {
    validateCatalogChangeEventPageOptions(options);
    const scope = catalogChangeEventScope(this.name);
    const after = decodeCatalogChangeEventCursor(options.pageToken, scope);
    const { rows } = await this.pool.query(
      'SELECT event_id, occurred_at_ms, event_type, table_namespace, ' +
        'table_name, previous_table_namespace, previous_table_name, ' +
        'metadata_location, previous_metadata_location, principal_id, ' +
        'request_id, request_method, request_path FROM ' +
        'iceberg_catalog_change_events WHERE catalog_name = $1 AND ' +
        'event_id > $2 ORDER BY event_id LIMIT $3',
      [this.name, after ?? '0', options.pageSize + 1],
    );
    options.signal?.throwIfAborted();
    return catalogChangeEventPage(rows, options.pageSize, scope);
  }

}
