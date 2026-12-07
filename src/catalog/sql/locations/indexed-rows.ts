import { isRecord } from '../../../metadata/schema/values.js';

export function addTableLocationIndexRow(
  row: unknown,
  locations: Map<string, string>,
): void {
  if (!isRecord(row)) {
    return;
  }
  const {
    catalog_name: catalogName, table_namespace: tableNamespace,
    table_name: tableName,
  } = row;
  if (
    typeof catalogName !== 'string' ||
    typeof tableNamespace !== 'string' ||
    typeof tableName !== 'string'
  ) {
    return;
  }
  const key = `${catalogName}\0${tableNamespace}\0${tableName}`;
  if (typeof row.table_location === 'string') {
    locations.set(key, row.table_location);
  }
  if (typeof row.metadata_location === 'string') {
    locations.set(key + '\0metadata', row.metadata_location);
  }
}
