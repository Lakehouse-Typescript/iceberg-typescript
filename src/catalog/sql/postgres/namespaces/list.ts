import { string } from '../../../../metadata/index.js';
import { functionRelation } from '../../catalog/function.js';
import type { PostgreSQLQueries } from '../database.js';
import { namespaceDescendantPattern } from '../database.js';

export async function listPostgreSQLNamespaces(
  db: PostgreSQLQueries,
  catalogName: string,
  parent: string,
  functions: boolean,
  first = false,
  limit?: number,
): Promise<string[]> {
  const condition = (column: string) =>
    `${column} = $2 OR ${column} LIKE $3 ESCAPE '!'`;
  const prefix = parent ? parent + '.' : '';
  const pattern = namespaceDescendantPattern(prefix);
  const { rows } = await db.query(
    'SELECT table_namespace AS name FROM iceberg_tables WHERE ' +
      'catalog_name = $1 ' +
      `AND (${condition('table_namespace')}) ` +
      (first ? 'UNION ALL ' : 'UNION ') +
      'SELECT table_namespace AS name FROM ' +
      'iceberg_catalog_deleted_tabulars WHERE catalog_name = $1 ' +
      `AND (${condition('table_namespace')}) ` +
      (first ? 'UNION ALL ' : 'UNION ') +
      ('SELECT namespace AS name FROM iceberg_namespace_properties ' +
        'WHERE catalog_name = $1 ') +
      `AND (${condition('namespace')}) ` +
      (functions
        ? (first ? 'UNION ALL ' : 'UNION ') +
          `SELECT table_namespace AS name FROM ${functionRelation} ` +
          'WHERE catalog_name = $1 ' +
          `AND (${condition('table_namespace')})`
        : '') +
      (first
        ? ' LIMIT 1'
        : ' ORDER BY name' + (limit === undefined ? '' : ' LIMIT $4')),
    [catalogName, parent, pattern,
      ...(first || limit === undefined ? [] : [limit])],
  );
  return rows.map((row) => string(row.name, 'namespace'));
}
