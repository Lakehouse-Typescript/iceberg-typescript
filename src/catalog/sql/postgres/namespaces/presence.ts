import { functionRelation } from '../../catalog/function.js';

type NamespaceRelation = readonly [relation: string, column: string];

function namespaceRelations(functions: boolean): NamespaceRelation[] {
  const relations: NamespaceRelation[] = [
    ['iceberg_tables', 'table_namespace'],
    ['iceberg_catalog_deleted_tabulars', 'table_namespace'],
    ['iceberg_namespace_properties', 'namespace'],
  ];
  if (functions) {
    relations.push([functionRelation, 'table_namespace']);
  }
  return relations;
}

export function namespacePresenceSql(
  name: string,
  functions: boolean,
): string {
  if (!name) {
    return 'SELECT $3::text IS NOT NULL AS found';
  }
  const sources = namespaceRelations(functions).map(([relation, column]) =>
    'SELECT 1 FROM ' + relation + ' WHERE catalog_name = $1 AND (' +
    column + ' = $2 OR ' + column + " LIKE $3 ESCAPE '!')"
  );
  return 'SELECT EXISTS (SELECT 1 FROM (' + sources.join(' UNION ALL ') +
    ') AS namespace_items) AS found';
}

export function namespaceChildSources(functions: boolean): string {
  return namespaceRelations(functions).map(([relation, column]) =>
    'SELECT 1 FROM ' + relation + ' WHERE catalog_name = $1 AND ' +
      column + " LIKE $3 ESCAPE '!'"
  ).join(' UNION ALL ');
}

export function namespaceObjectSources(functions: boolean): string {
  const relations = namespaceRelations(functions).filter(
    ([relation]) => relation !== 'iceberg_namespace_properties',
  );
  return relations.map(([relation, column]) =>
    'SELECT 1 FROM ' + relation + ' WHERE catalog_name = $1 AND ' +
      column + ' = $2'
  ).join(' UNION ALL ');
}
