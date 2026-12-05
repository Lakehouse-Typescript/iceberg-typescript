import type { CatalogObjectKind } from '../database.js';

export function postgresCatalogObjectFilter(
  kind: CatalogObjectKind,
  typedRecords: boolean,
): string {
  if (kind === 'function') {
    return '';
  }
  if (kind === 'view') {
    return " AND iceberg_type = 'VIEW'";
  }
  if (typedRecords) {
    return " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)";
  }
  // Java can add the type column while a v0 catalog is still running.
  return " AND coalesce(to_jsonb(iceberg_tables)->>'iceberg_type', " +
    "'TABLE') = 'TABLE'";
}
