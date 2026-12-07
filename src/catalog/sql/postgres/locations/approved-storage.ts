import type { TableStoragePlacement } from '../../../types.js';
import { tableStorageApprovals } from '../../locations/approved-storage.js';
import type { PostgreSQLQueries, TableKey } from '../database.js';
import { tableKey } from '../database.js';

export async function readTableStorageApproval(
  client: PostgreSQLQueries,
  key: TableKey,
): Promise<Record<string, unknown> | undefined> {
  const { rows: [approval] } = await client.query(
    'SELECT approved_storage_location, approved_storage_uuid ' +
      `FROM ${tableStorageApprovals} WHERE ` + tableKey,
    [...key],
  );
  return approval;
}

export async function writeTableStorageApproval(
  client: PostgreSQLQueries,
  key: TableKey,
  metadata?: TableStoragePlacement,
): Promise<void> {
  if (!metadata) {
    await client.query(`DELETE FROM ${tableStorageApprovals} WHERE ` +
      tableKey, [...key]);
    return;
  }
  await client.query(
    `INSERT INTO ${tableStorageApprovals} (` +
      'catalog_name, table_namespace, table_name, ' +
      'approved_storage_location, approved_storage_uuid) ' +
      'VALUES ($1, $2, $3, $4, $5) ' +
      'ON CONFLICT (catalog_name, table_namespace, table_name) ' +
      'DO UPDATE SET ' +
      'approved_storage_location = excluded.approved_storage_location, ' +
      'approved_storage_uuid = excluded.approved_storage_uuid',
    [...key, metadata.location, metadata['table-uuid']?.toLowerCase() ?? null],
  );
}
