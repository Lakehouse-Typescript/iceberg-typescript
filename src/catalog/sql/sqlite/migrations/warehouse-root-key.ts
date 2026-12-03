import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import { isRecord } from '../../../../metadata/schema/values.js';
import { normalizeWarehouseLocation } from '../../catalog/registry.js';

export function migrateWarehouseRootKeys(
  db: DatabaseSync,
  warehousesTable: string,
): void {
  const rows: unknown[] = db.prepare(
    `SELECT warehouse_id, storage_location FROM ${warehousesTable}`,
  ).all();
  const update = db.prepare(
    `UPDATE ${warehousesTable} SET storage_root_key = ? ` +
      'WHERE warehouse_id = ? AND storage_root_key <> ?',
  );
  for (const row of rows) {
    if (
      !isRecord(row) ||
      typeof row['warehouse_id'] !== 'string' ||
      typeof row['storage_location'] !== 'string'
    ) {
      throw catalogError('INTERNAL_ERROR', 'Invalid stored warehouse');
    }
    const rootKey = normalizeWarehouseLocation(row['storage_location'])
      .rootKey;
    update.run(rootKey, row['warehouse_id'], rootKey);
  }
}
