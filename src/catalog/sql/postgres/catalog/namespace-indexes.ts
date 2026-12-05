import type { PostgreSQLClient } from '../database.js';

export async function createNamespaceHierarchyIndexes(
  client: PostgreSQLClient,
): Promise<void> {
  await client.query(
    'CREATE INDEX IF NOT EXISTS iceberg_tables_namespace_hierarchy ' +
      'ON iceberg_tables (catalog_name, ' +
      "(split_part(table_namespace, '.', 1)), " +
      "(split_part(table_namespace, '.', 2)), " +
      "(split_part(table_namespace, '.', 3)), " +
      "(split_part(table_namespace, '.', 4)), " +
      "(split_part(table_namespace, '.', 5)))",
  );
  await client.query(
    'CREATE INDEX IF NOT EXISTS ' +
      'iceberg_namespace_properties_hierarchy ' +
      'ON iceberg_namespace_properties (catalog_name, ' +
      "(split_part(namespace, '.', 1)), " +
      "(split_part(namespace, '.', 2)), " +
      "(split_part(namespace, '.', 3)), " +
      "(split_part(namespace, '.', 4)), " +
      "(split_part(namespace, '.', 5)))",
  );
}
