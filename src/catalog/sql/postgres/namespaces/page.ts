import { awaitWithSignal } from '../../../../runtime/abort.js';
import { string } from '../../../../metadata/index.js';
import { functionRelation } from '../../catalog/function.js';
import type { Namespace } from '../../../types.js';
import type { CatalogPageRequest } from '../../pagination/page-token.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../../pagination/page-token.js';
import {
  namespaceDescendantPattern,
  namespaceName,
} from '../database.js';
import type { PostgreSQLPool } from '../database.js';

const maximumRootNamespaceIndexWalkPageSize = 1_000;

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
  const { query, values, queryName } = buildNestedNamespacePageQuery(
    catalogName,
    parentName,
    options,
    after,
    functions,
  );
  const result = pool.queryNamed
    ? pool.queryNamed(queryName, query, values)
    : pool.query(query, values);
  const { rows } = await awaitWithSignal(result, options.signal);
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

function buildNestedNamespacePageQuery(
  catalogName: string,
  parentName: string,
  options: CatalogPageRequest,
  after: string | undefined,
  functions: boolean,
): { query: string; values: unknown[]; queryName: string } {
  const prefix = parentName + '.';
  const pattern = namespaceDescendantPattern(prefix);
  const parentParts = parentName.split('.');
  const childIndex = parentParts.length + 1;
  let query: string;
  let values: unknown[];
  let queryShape: string;
  if (childIndex <= 5) {
    const afterParameter = 3 + parentParts.length;
    const limitParameter = afterParameter + (after === undefined ? 0 : 1);
    const sources = [
      namespaceChildSource(
        'iceberg_tables', 'table_namespace', parentParts, childIndex,
        after, afterParameter, limitParameter,
      ),
      namespaceChildSource(
        'iceberg_catalog_deleted_tabulars', 'table_namespace', parentParts,
        childIndex, after, afterParameter, limitParameter,
      ),
      namespaceChildSource(
        'iceberg_namespace_properties', 'namespace', parentParts, childIndex,
        after, afterParameter, limitParameter,
      ),
      ...(functions
        ? [namespaceChildSource(
          functionRelation, 'table_namespace', parentParts, childIndex,
          after, afterParameter, limitParameter,
        )]
        : []),
    ].join(' UNION ALL ');
    const afterClause = after === undefined
      ? ''
      : 'WHERE name > $' + afterParameter;
    query =
      'WITH parent_exists AS (' +
        "SELECT EXISTS (SELECT 1 FROM iceberg_namespace_properties " +
        "WHERE catalog_name = $1 AND namespace = $2 AND " +
        "property_key = 'exists') AS found), " +
        'candidates(name) AS (' + sources + '), ' +
        'children(name) AS (SELECT DISTINCT name FROM candidates), ' +
        'page(name) AS (SELECT name FROM children ' + afterClause +
          ' ORDER BY name LIMIT $' + limitParameter + ') ' +
        'SELECT page.name, parent_exists.found AS parent_exists ' +
        'FROM parent_exists LEFT JOIN page ON TRUE ' +
        'ORDER BY page.name NULLS LAST';
    values = [
      catalogName,
      parentName,
      ...parentParts,
      ...(after === undefined ? [] : [after]),
      options.pageSize + 1,
    ];
    queryShape = 'hierarchy' + childIndex;
  } else {
    const sources = [
      'SELECT table_namespace AS name FROM iceberg_tables ' +
        "WHERE catalog_name = $1 AND table_namespace LIKE $3 ESCAPE '!'",
      'SELECT table_namespace AS name FROM iceberg_catalog_deleted_tabulars ' +
        "WHERE catalog_name = $1 AND table_namespace LIKE $3 ESCAPE '!'",
      'SELECT DISTINCT namespace AS name FROM iceberg_namespace_properties ' +
        "WHERE catalog_name = $1 AND namespace LIKE $3 ESCAPE '!'",
      ...(functions
        ? ['SELECT table_namespace AS name FROM ' + functionRelation + ' ' +
          "WHERE catalog_name = $1 AND table_namespace LIKE $3 ESCAPE '!'"]
        : []),
    ].join(' UNION ALL ');
    const afterParameter = 5;
    const limitParameter = afterParameter + (after === undefined ? 0 : 1);
    const afterClause = after === undefined
      ? ''
      : 'WHERE name > $' + afterParameter;
    query =
      'WITH parent_exists AS (' +
        "SELECT EXISTS (SELECT 1 FROM iceberg_namespace_properties " +
        "WHERE catalog_name = $1 AND namespace = $2 AND " +
        "property_key = 'exists') AS found), " +
        'candidates(name) AS (' + sources + '), ' +
        "children(name) AS (SELECT DISTINCT split_part(name, '.', $4) " +
          'FROM candidates), ' +
        'page(name) AS (SELECT name FROM children ' + afterClause +
          ' ORDER BY name LIMIT $' + limitParameter + ') ' +
        'SELECT page.name, parent_exists.found AS parent_exists ' +
        'FROM parent_exists LEFT JOIN page ON TRUE ' +
        'ORDER BY page.name NULLS LAST';
    values = [
      catalogName,
      parentName,
      pattern,
      childIndex,
      ...(after === undefined ? [] : [after]),
      options.pageSize + 1,
    ];
    queryShape = 'fallback' + childIndex;
  }
  const queryName = `iceberg_namespaces_page_nested_${
    after === undefined ? 'first' : 'after'
  }_${functions ? 'functions' : 'base'}`;
  return { query, values, queryName: queryName + '_' + queryShape };
}

function namespaceChildSource(
  relation: string,
  namespaceColumn: string,
  parentParts: readonly string[],
  childIndex: number,
  after: string | undefined,
  afterParameter: number,
  limitParameter: number,
): string {
  const child = 'split_part(' + namespaceColumn + ", '.', " +
    childIndex + ')';
  const parentPartsWhere = parentParts.map((_, index) =>
    'split_part(' + namespaceColumn + ", '.', " + (index + 1) +
      ') = $' + (index + 3)
  ).join(' AND ');
  const afterWhere = after === undefined
    ? ''
    : ' AND ' + child + ' > $' + afterParameter;
  return 'SELECT name FROM (SELECT DISTINCT ' + child + ' AS name FROM ' +
    relation + ' WHERE catalog_name = $1 AND ' + parentPartsWhere +
    ' AND ' + child + " <> ''" + afterWhere +
    ' ORDER BY name LIMIT $' + limitParameter + ') AS child_source';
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
  const query =
    options.pageSize <= maximumRootNamespaceIndexWalkPageSize
      ? rootNamespaceIndexWalkQuery(
        afterParameter,
        limitParameter,
        functions,
      )
      : 'WITH candidates(name) AS (' + sources.join(' UNION ALL ') + '), ' +
        'children(name) AS (SELECT DISTINCT name FROM candidates) ' +
        `SELECT name FROM children ORDER BY name LIMIT ${limitParameter}`;
  const values = [
    catalogName,
    ...(after === undefined ? [] : [after]),
    options.pageSize + 1,
  ];
  const queryName = `iceberg_namespaces_page_root_${
    after === undefined ? 'first' : 'after'
  }_${functions ? 'functions' : 'base'}${
    options.pageSize <= maximumRootNamespaceIndexWalkPageSize
      ? '_walk'
      : '_scan'
  }`;
  const result = pool.queryNamed
    ? pool.queryNamed(queryName, query, values)
    : pool.query(query, values);
  const { rows } = await awaitWithSignal(result, options.signal);
  const names = rows.map((row) => string(row.name, 'namespace name'));
  return catalogPage(
    names.map((name) => [...parent, name]),
    options.pageSize,
    scope,
    (value) => value[value.length - 1] ?? '',
  );
}

function rootNamespaceIndexWalkQuery(
  afterParameter: string | undefined,
  limitParameter: string,
  functions: boolean,
): string {
  const sources = [
    rootNamespaceWalkCandidate(
      'iceberg_tables', 'table_namespace', false, afterParameter,
    ),
    rootNamespaceWalkCandidate(
      'iceberg_catalog_deleted_tabulars', 'table_namespace', false,
      afterParameter,
    ),
    rootNamespaceWalkCandidate(
      'iceberg_namespace_properties', 'namespace', true, afterParameter,
    ),
    ...(functions
      ? [rootNamespaceWalkCandidate(
        functionRelation, 'table_namespace', false, afterParameter,
      )]
      : []),
  ];
  const nextSources = [
    rootNamespaceWalkCandidate(
      'iceberg_tables', 'table_namespace', false, 'root_names.name',
    ),
    rootNamespaceWalkCandidate(
      'iceberg_catalog_deleted_tabulars', 'table_namespace', false,
      'root_names.name',
    ),
    rootNamespaceWalkCandidate(
      'iceberg_namespace_properties', 'namespace', true, 'root_names.name',
    ),
    ...(functions
      ? [rootNamespaceWalkCandidate(
        functionRelation, 'table_namespace', false, 'root_names.name',
      )]
      : []),
  ];
  const firstName =
    'SELECT MIN(name) AS name FROM (' + sources.join(' UNION ALL ') +
    ') AS first_candidates';
  const nextName =
    'SELECT MIN(name) AS name FROM (' + nextSources.join(' UNION ALL ') +
    ') AS next_candidates';
  return 'WITH RECURSIVE root_names(name, position) AS (' +
    'SELECT first_name.name, 1 FROM (' + firstName + ') AS first_name ' +
    'WHERE first_name.name IS NOT NULL ' +
    'UNION ALL ' +
    'SELECT next_name.name, root_names.position + 1 FROM root_names ' +
    'CROSS JOIN LATERAL (' + nextName + ') AS next_name ' +
    `WHERE root_names.position < ${limitParameter} ` +
    'AND next_name.name IS NOT NULL) ' +
    'SELECT name FROM root_names ORDER BY name';
}

function rootNamespaceWalkCandidate(
  relation: string,
  namespaceColumn: string,
  namespaceProperties: boolean,
  afterExpression: string | undefined,
): string {
  const child = `split_part(${namespaceColumn}, '.', 1)`;
  return `(SELECT ${child} AS name FROM ${relation} ` +
    'WHERE catalog_name = $1 ' +
    (namespaceProperties ? "AND property_key = 'exists' " : '') +
    `AND ${child} <> '' ` +
    (afterExpression === undefined
      ? ''
      : `AND ${child} > ${afterExpression} `) +
    `ORDER BY ${child} LIMIT 1)`;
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
