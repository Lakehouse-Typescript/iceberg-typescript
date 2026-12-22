import { catalogError } from '../../../errors.js';
import type { DatabaseSync } from 'node:sqlite';
import { string } from '../../../../metadata/index.js';
import type { Namespace, TableIdentifier } from '../../../types.js';
import { functionRelation } from '../../catalog/function.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../../pagination/page-token.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';
import { objectRelation, namespaceName } from '../database.js';
import type { CatalogObjectKind } from '../database.js';

export function sqliteNamespaceExists(
  db: DatabaseSync,
  catalog: string,
  name: string,
  functions: boolean,
): boolean {
  if (!name) {
    return true;
  }
  // The range uses the catalog/namespace index for descendants.
  const parameters = [catalog, name, name + '.', name + '/'];
  const sources = [
    'SELECT 1 AS found FROM iceberg_tables WHERE catalog_name = ? ' +
      'AND (table_namespace = ? OR (table_namespace >= ? AND ' +
      'table_namespace < ?))',
    'SELECT 1 AS found FROM iceberg_catalog_deleted_tabulars ' +
      'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
      '(table_namespace >= ? AND table_namespace < ?))',
    'SELECT 1 AS found FROM iceberg_namespace_properties ' +
      'WHERE catalog_name = ? AND (namespace = ? OR ' +
      '(namespace >= ? AND namespace < ?))',
    ...(functions
      ? [`SELECT 1 AS found FROM ${functionRelation} ` +
        'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
        '(table_namespace >= ? AND table_namespace < ?))']
      : []),
  ].join(' UNION ALL ');
  return db.prepare(
    `SELECT 1 FROM (${sources}) AS namespace_matches LIMIT 1`,
  ).get(
    ...parameters,
    ...parameters,
    ...parameters,
    ...(functions ? parameters : []),
  ) !== undefined;
}

/** Visits each distinct namespace through the catalog's covering indexes. */
export function sqliteRootNamespaceNames(
  db: DatabaseSync,
  catalog: string,
  functions: boolean,
  limit?: number,
): string[] {
  const relations = [
    ['iceberg_tables', 'table_namespace'],
    ['iceberg_catalog_deleted_tabulars', 'table_namespace'],
    ['iceberg_namespace_properties', 'namespace'],
    ...(functions ? [[functionRelation, 'table_namespace']] : []),
  ];
  const sources = relations.map(([table, column], index) =>
    `names${index}(name) AS (` +
      `SELECT (SELECT min(${column}) FROM ${table} WHERE catalog_name = ?) ` +
      `UNION ALL SELECT (SELECT min(${column}) FROM ${table} ` +
      `WHERE catalog_name = ? AND ${column} > names${index}.name) ` +
      `FROM names${index} WHERE name IS NOT NULL)`,
  );
  const union = relations.map((_relation, index) =>
    `SELECT name FROM names${index} WHERE name IS NOT NULL`,
  ).join(' UNION ');
  return db.prepare(
    'WITH RECURSIVE ' + sources.join(', ') + ' ' + union +
      ' ORDER BY name' + (limit === undefined ? '' : ' LIMIT ?'),
  ).all(
    ...relations.flatMap(() => [catalog, catalog]),
    ...(limit === undefined ? [] : [limit]),
  ).map((row) => string(row.name, 'namespace name'));
}

export function sqliteNamespacesPage(
  db: DatabaseSync,
  catalog: string,
  parent: Namespace,
  options: CatalogPageRequest,
  functions: boolean,
): {
  values: readonly Namespace[];
  nextPageToken: string | null;
} {
  options.signal?.throwIfAborted();
  const parentName = namespaceName(parent);
  if (!sqliteNamespaceExists(db, catalog, parentName, functions)) {
    throw catalogError(
      'CATALOG_NOT_FOUND',
      'No such SQLite catalog namespace ' + parentName,
    );
  }
  const scope = JSON.stringify([catalog, 'namespaces', parentName]);
  const after = decodeCatalogPageToken(options.pageToken, scope);
  const prefix = parentName ? parentName + '.' : '';
  const parameters = [catalog, parentName, prefix, prefix];
  const sources = [
    'SELECT table_namespace AS name FROM iceberg_tables ' +
      'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
      'substr(table_namespace, 1, length(?)) = ?)',
    'SELECT table_namespace AS name FROM iceberg_catalog_deleted_tabulars ' +
      'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
      'substr(table_namespace, 1, length(?)) = ?)',
    'SELECT namespace AS name FROM iceberg_namespace_properties ' +
      'WHERE catalog_name = ? AND (namespace = ? OR ' +
      'substr(namespace, 1, length(?)) = ?)',
    ...(functions
      ? [`SELECT table_namespace AS name FROM ${functionRelation} ` +
        'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
        'substr(table_namespace, 1, length(?)) = ?)']
      : []),
  ].join(' UNION ');
  const rows = db.prepare(
    `WITH candidates(name) AS (${sources}), ` +
      'tails(value) AS (SELECT substr(name, length(?) + 1) FROM candidates ' +
      'WHERE name <> ?), children(name) AS (SELECT DISTINCT CASE ' +
      "WHEN instr(value, '.') > 0 THEN substr(value, 1, " +
      "instr(value, '.') - 1) ELSE value END FROM tails) " +
      'SELECT name FROM children WHERE (? IS NULL OR name > ?) ' +
      'ORDER BY name LIMIT ?',
  ).all(
    ...parameters,
    ...parameters,
    ...parameters,
    ...(functions ? parameters : []),
    prefix,
    parentName,
    after ?? null,
    after ?? null,
    options.pageSize + 1,
  );
  options.signal?.throwIfAborted();
  return catalogPage(
    rows.map((row) => [...parent, string(row.name, 'namespace name')]),
    options.pageSize,
    scope,
    (value) => value[value.length - 1] ?? '',
  );
}

export function sqliteObjectsPage(
  db: DatabaseSync,
  catalog: string,
  namespace: Namespace,
  kind: CatalogObjectKind,
  filter: string,
  functions: boolean,
  options: CatalogPageRequest,
): {
  values: readonly TableIdentifier[];
  nextPageToken: string | null;
} {
  options.signal?.throwIfAborted();
  const name = namespaceName(namespace);
  if (!sqliteNamespaceExists(db, catalog, name, functions)) {
    throw catalogError(
      'CATALOG_NOT_FOUND',
      'No such SQLite catalog namespace ' + name,
    );
  }
  if (kind === 'function' && !functions) {
    return { values: [], nextPageToken: null };
  }
  const scope = JSON.stringify([catalog, kind, name]);
  const after = decodeCatalogPageToken(options.pageToken, scope) ?? '';
  const rows = db.prepare(
    `SELECT table_name FROM ${objectRelation(kind)} ` +
      'WHERE catalog_name = ? AND table_namespace = ?' +
      filter + ' AND table_name > ? ORDER BY table_name LIMIT ?',
  ).all(catalog, name, after, options.pageSize + 1);
  options.signal?.throwIfAborted();
  return catalogPage(
    rows.map((row) => ({
      namespace: [...namespace],
      name: string(row.table_name, kind + ' name'),
    })),
    options.pageSize,
    scope,
    (value) => value.name,
  );
}

export function sqliteNamespaceNames(
  db: DatabaseSync,
  catalog: string,
  parent: string,
  functions: boolean,
  limit?: number,
): string[] {
  if (!parent) {
    return sqliteRootNamespaceNames(db, catalog, functions, limit);
  }
  const parameters = [catalog, parent, parent + '.', parent + '/'];
  const sources = [
    'SELECT table_namespace AS name FROM iceberg_tables ' +
      'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
      '(table_namespace >= ? AND table_namespace < ?))',
    'SELECT table_namespace AS name FROM iceberg_catalog_deleted_tabulars ' +
      'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
      '(table_namespace >= ? AND table_namespace < ?))',
    'SELECT namespace AS name FROM iceberg_namespace_properties ' +
      'WHERE catalog_name = ? AND (namespace = ? OR ' +
      '(namespace >= ? AND namespace < ?))',
    ...(functions ? [
      `SELECT table_namespace AS name FROM ${functionRelation} ` +
      'WHERE catalog_name = ? AND (table_namespace = ? OR ' +
      '(table_namespace >= ? AND table_namespace < ?))',
    ] : []),
  ].join(' UNION ');
  return db.prepare(
    sources + ' ORDER BY name' + (limit === undefined ? '' : ' LIMIT ?'),
  )
    .all(...parameters, ...parameters, ...parameters,
      ...(functions ? parameters : []), ...(limit === undefined ? [] : [limit]))
    .map((row) => string(row.name, 'namespace name'));
}
