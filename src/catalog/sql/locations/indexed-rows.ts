import { isRecord } from '../../../metadata/schema/values.js';

export function addTableLocationIndexRow(
  row: unknown,
  locations: Map<string, string>,
): void {
  if (!isRecord(row)) {
    return;
  }
  const { catalog_name, table_namespace, table_name } = row;
  if (
    typeof catalog_name !== 'string' ||
    typeof table_namespace !== 'string' ||
    typeof table_name !== 'string'
  ) {
    return;
  }
  const key = `${catalog_name}\0${table_namespace}\0${table_name}`;
  if (typeof row.table_location === 'string') {
    locations.set(key, row.table_location);
  }
  if (typeof row.metadata_location === 'string') {
    locations.set(key + '\0metadata', row.metadata_location);
  }
}
