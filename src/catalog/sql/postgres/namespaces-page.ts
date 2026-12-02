import { awaitWithSignal } from '../../../runtime/abort.js';
import { string } from '../../../metadata/index.js';
import { functionRelation } from '../function.js';
import type { Namespace } from '../../types.js';
import type { CatalogPageRequest } from '../page-token.js';
import { catalogPage, decodeCatalogPageToken } from '../page-token.js';
import {
  namespaceDescendantPattern,
  namespaceName,
} from './common.js';
import type { PostgreSQLPool } from './common.js';

export async function postgresqlNamespacesPage(
  pool: PostgreSQLPool,
  catalogName: string,
  parent: Namespace,
  options: CatalogPageRequest,
  hasFunctionRelation: () => Promise<boolean>,
  requireNamespace: (name: string) => Promise<void>,
) {
  options.signal?.throwIfAborted();
  const parentName = namespaceName(parent);
  const scope = JSON.stringify([catalogName, 'namespaces', parentName]);
  const after = decodeCatalogPageToken(options.pageToken, scope);
  const functions = await hasFunctionRelation();
  if (!parentName) {
    return await postgresqlRootNamespacesPage(
      pool,
      catalogName,
      parent,
      options,
      scope,
      after,
      functions,
    );
  }
  const prefix = parentName + '.';
  const pattern = namespaceDescendantPattern(prefix);
  const sources = [
    'SELECT table_namespace AS name FROM iceberg_tables ' +
      "WHERE catalog_name = $1 AND (table_namespace = $2 OR " +
      "table_namespace LIKE $3 ESCAPE '!')",
    'SELECT table_namespace AS name FROM iceberg_catalog_deleted_tabulars ' +
      "WHERE catalog_name = $1 AND (table_namespace = $2 OR " +
      "table_namespace LIKE $3 ESCAPE '!')",
    'SELECT namespace AS name FROM iceberg_namespace_properties ' +
      "WHERE catalog_name = $1 AND (namespace = $2 OR " +
      "namespace LIKE $3 ESCAPE '!')",
    ...(functions
      ? [`SELECT table_namespace AS name FROM ${functionRelation} ` +
        "WHERE catalog_name = $1 AND (table_namespace = $2 OR " +
        "table_namespace LIKE $3 ESCAPE '!')"]
      : []),
  ].join(' UNION ALL ');
  const afterClause = after === undefined ? '' : 'WHERE name > $4';
  const limitParameter = after === undefined ? '$4' : '$5';
  const start = parentName ? 'char_length($2) + 2' : '1';
  const { rows } = await awaitWithSignal(pool.query(
    'WITH parent_exists AS (' +
      "SELECT EXISTS (SELECT 1 FROM iceberg_namespace_properties " +
      "WHERE catalog_name = $1 AND namespace = $2 AND " +
      "property_key = 'exists') " +
      'AS found), ' +
      `candidates(name) AS (${sources}), ` +
      `tails(value) AS (SELECT substring(name from ${start}) FROM candidates ` +
      'WHERE name <> $2), children(name) AS (SELECT DISTINCT CASE ' +
      "WHEN strpos(value, '.') > 0 THEN substring(value from 1 for " +
      "strpos(value, '.') - 1) ELSE value END FROM tails), " +
      `page(name) AS (SELECT name FROM children ${afterClause} ` +
      `ORDER BY name LIMIT ${limitParameter}) ` +
      'SELECT page.name, parent_exists.found AS parent_exists ' +
      'FROM parent_exists LEFT JOIN page ON TRUE ' +
      'ORDER BY page.name NULLS LAST',
    [
      catalogName,
      parentName,
      pattern,
      ...(after === undefined ? [] : [after]),
      options.pageSize + 1,
    ],
  ), options.signal);
  if (rows[0]?.parent_exists !== true) {
    await requireNamespace(parentName);
  }
  const names = rows.flatMap((row) => typeof row.name === 'string'
    ? [string(row.name, 'namespace name')]
    : []);
  return catalogPage(
    names.map((name) => [...parent, name]),
    options.pageSize,
    scope,
    (value) => value[value.length - 1] ?? '',
  );
}

async function postgresqlRootNamespacesPage(
  pool: PostgreSQLPool,
  catalogName: string,
  parent: Namespace,
  options: CatalogPageRequest,
  scope: string,
  after: string | undefined,
  functions: boolean,
) {
  const limitParameter = after === undefined ? '$2' : '$3';
  const afterParameter = after === undefined ? undefined : '$2';
  const sources = [
    rootNamespaceSource('iceberg_tables', 'table_namespace', false,
      afterParameter, limitParameter),
    rootNamespaceSource('iceberg_catalog_deleted_tabulars', 'table_namespace',
      false, afterParameter, limitParameter),
    rootNamespaceSource('iceberg_namespace_properties', 'namespace', true,
      afterParameter, limitParameter),
    ...(functions
      ? [rootNamespaceSource(functionRelation, 'table_namespace', false,
        afterParameter, limitParameter)]
      : []),
  ];
  const { rows } = await awaitWithSignal(pool.query(
    'WITH candidates(name) AS (' + sources.join(' UNION ALL ') + '), ' +
      'children(name) AS (SELECT DISTINCT name FROM candidates) ' +
      `SELECT name FROM children ORDER BY name LIMIT ${limitParameter}`,
    [
      catalogName,
      ...(after === undefined ? [] : [after]),
      options.pageSize + 1,
    ],
  ), options.signal);
  const names = rows.map((row) => string(row.name, 'namespace name'));
  return catalogPage(
    names.map((name) => [...parent, name]),
    options.pageSize,
    scope,
    (value) => value[value.length - 1] ?? '',
  );
}

function rootNamespaceSource(
  relation: string,
  namespaceColumn: string,
  namespaceProperties: boolean,
  afterParameter: string | undefined,
  limitParameter: string,
): string {
  const child = `split_part(${namespaceColumn}, '.', 1)`;
  return 'SELECT name FROM (SELECT DISTINCT ' + child + ' AS name FROM ' +
    `${relation} WHERE catalog_name = $1 ` +
    (namespaceProperties ? "AND property_key = 'exists' " : '') +
    `AND ${child} <> '' ` +
    (afterParameter === undefined
      ? ''
      : `AND ${child} > ${afterParameter} `) +
    `ORDER BY name LIMIT ${limitParameter}) AS root_children`;
}
