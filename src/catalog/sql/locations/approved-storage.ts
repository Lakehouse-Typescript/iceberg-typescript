import { catalogError } from '../../errors.js';
import { catalogIdentifierVarcharLength } from '../constants.js';
import type { TableStoragePlacement } from '../../types.js';
import { isSameLocation } from './location.js';

export const tableStorageApprovals = 'iceberg_catalog_table_storage_approvals';

export const createTableStorageApprovals =
  `CREATE TABLE IF NOT EXISTS ${tableStorageApprovals} (` +
  `catalog_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
  `table_namespace VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
  `table_name VARCHAR(${catalogIdentifierVarcharLength}) NOT NULL, ` +
  'approved_storage_location TEXT NOT NULL, approved_storage_uuid TEXT, ' +
  'PRIMARY KEY (catalog_name, table_namespace, table_name), ' +
  'FOREIGN KEY (catalog_name, table_namespace, table_name) ' +
  'REFERENCES iceberg_tables (catalog_name, table_namespace, table_name) ' +
  'ON DELETE CASCADE ON UPDATE CASCADE)';

export function matchesApprovedTableStorage(
  approval: Readonly<Record<string, unknown>> | undefined,
  metadata: TableStoragePlacement,
): boolean {
  return typeof approval?.approved_storage_location === 'string' &&
    isSameLocation(approval.approved_storage_location, metadata.location) &&
    (approval.approved_storage_uuid === null ||
      approval.approved_storage_uuid === metadata['table-uuid']?.toLowerCase());
}

export function restoredStorageApproval(
  approval: Readonly<Record<string, unknown>>,
  metadata: TableStoragePlacement | undefined,
): TableStoragePlacement | undefined {
  if (typeof approval.approved_storage_location !== 'string') {
    return undefined;
  }
  if (!metadata || !matchesApprovedTableStorage(approval, metadata)) {
    throw catalogError(
      'INVALID_METADATA', 'Deleted table storage approval changed',
    );
  }
  return metadata;
}
