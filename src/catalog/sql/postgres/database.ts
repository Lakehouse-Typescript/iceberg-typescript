import { isDeepStrictEqual } from 'node:util';
import {
  claimCleanupJob,
  cleanupJobs,
  cleanupPointers,
  cleanupTable,
  createCleanupTable,
  completeCleanupJob,
  deferCleanupJob,
  heldCleanupClaim,
  insertCleanupJob,
  metadataCleanupConflict,
  selectCleanupJobs,
} from '../maintenance/retention.js';
import type {
  CleanupQueue, MetadataCleanupCandidate,
} from '../maintenance/retention.js';
import { metastoreIdentifiers, metastoreNamespaceProperties }
  from '../catalog/identifiers.js';
import { catalogError } from '../../errors.js';
import { isAbsolute } from 'node:path';
import { metadataLocationString } from '../../../metadata/location.js';
import type { MetastoreTransaction } from '../transactions/transaction.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import {
  isRemoteMetastorePath,
  metastoreDirectory,
  metastoreLocation,
} from '../locations/location.js';
import { currentCatalogChangeEventContext } from
  '../events/context.js';

export interface PostgreSQLQueries {
  query(
    text: string,
    values?: unknown[],
  ): Promise<{ rows: Record<string, unknown>[]; rowCount: number | null }>;
  queryNamed?(
    name: string,
    text: string,
    values?: unknown[],
  ): Promise<{ rows: Record<string, unknown>[]; rowCount: number | null }>;
}

export interface PostgreSQLClient extends PostgreSQLQueries {
  release(destroy?: boolean): void;
}

export interface PostgreSQLPool extends PostgreSQLQueries {
  connect(): Promise<PostgreSQLClient>;
}

export function isPostgreSQLUniqueConflict(error: unknown): boolean {
  if (!error || typeof error !== 'object' || !('code' in error)) {
    return false;
  }
  return error.code === '23505';
}

export interface PostgreSQLCatalogOptions {
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  strictNamespaces?: boolean;
  allowCrossNamespaceRegistration?: boolean;
  remoteMetadataCleanup?: 'managed';
  initialize?: boolean;
}

export type {
  MetastoreCreateTableOptions as PostgreSQLCreateTableOptions,
  MetastoreViewCommitOptions as PostgreSQLViewCommitOptions,
  MetastoreViewResponse as PostgreSQLViewResponse,
} from '../types.js';

export { PostgreSQLTransactionUnknownError } from '../../errors.js';

export type PostgreSQLTransaction = MetastoreTransaction;

export const tableKey =
  'catalog_name = $1 AND table_namespace = $2 AND table_name = $3';

export const namespacePropertyKey = 'catalog_name = $1 AND namespace = $2';

export const namespacePropertyInsert =
  'INSERT INTO iceberg_namespace_properties (catalog_name, ' +
  'namespace, property_key, property_value) ' +
  'SELECT $1, $2, key, value FROM jsonb_each_text($3::jsonb)';

export const catalogsPresent =
  "SELECT to_regclass('iceberg_tables') IS NOT NULL AND " +
  "to_regclass('iceberg_namespace_properties') IS NOT NULL AS ready";

export const hasRecordType =
  "SELECT 1 FROM pg_attribute WHERE attrelid = 'iceberg_tables'::regclass " +
  "AND attname = 'iceberg_type' AND NOT attisdropped";

export {
  objectRelation, type CatalogObjectKind,
  type CatalogObjectKey as TableKey,
} from '../catalog/identifiers.js';

export const { component, namespaceName, objectKey } =
  metastoreIdentifiers('PostgreSQL');

export function namespaceDescendantPattern(prefix: string): string {
  return prefix.replace(/[!%_]/gu, '!$&') + '%';
}

export function registeredLocation(
  location: string | URL,
  remote: boolean,
): string {
  const path = metadataLocationString(location);
  if (isRemoteMetastorePath(path)) {
    return metastoreDirectory(path, remote);
  }
  return isAbsolute(path) || /^file:/i.test(path)
    ? path
    : metastoreLocation(metastoreDirectory(path, false));
}

export function propertyUpdates(
  properties: Readonly<Record<string, string>>,
): [string, string][] {
  return metastoreNamespaceProperties(
    properties, 'PostgreSQL namespace property',
  );
}

export async function transaction<T>(
  pool: PostgreSQLPool,
  work: (client: PostgreSQLClient) => Promise<T>,
  commitError?: (cause: unknown) => Error,
  signal?: AbortSignal,
  options: { eventContextInWork?: boolean } = {},
): Promise<T> {
  signal?.throwIfAborted();
  const client = await pool.connect();
  let destroy = false;
  try {
    signal?.throwIfAborted();
    await client.query('BEGIN');
    const context = currentCatalogChangeEventContext();
    if (context && !options.eventContextInWork) {
      await client.query(
        "SELECT set_config('iceberg.catalog_change_principal_id', $1, true), " +
          "set_config('iceberg.catalog_change_request_id', $2, true), " +
          "set_config('iceberg.catalog_change_request_method', $3, true), " +
          "set_config('iceberg.catalog_change_request_path', $4, true)",
        [
          context.principal.id,
          context.request.id,
          context.request.method,
          context.request.path,
        ],
      );
    }
    const result = await work(client);
    signal?.throwIfAborted();
    try {
      await client.query('COMMIT');
    } catch (error) {
      if (commitError) {
        // A connection that lost the commit reply cannot establish the outcome.
        destroy = true;
        throw commitError(error);
      }
      throw error;
    }
    return result;
  } catch (error) {
    if (!destroy) {
      try {
        await client.query('ROLLBACK');
      } catch {
        destroy = true;
      }
    }
    throw error;
  } finally {
    client.release(destroy);
  }
}

function parameters(text: string): string {
  let index = 0;
  return text.replaceAll('?', () => '$' + ++index);
}

export async function postgresCleanupExists(
  client: PostgreSQLQueries,
): Promise<boolean> {
  const { rows } = await client.query(
    'SELECT existing.relnamespace = pointers.relnamespace AS managed ' +
      "FROM pg_class AS pointers JOIN pg_class AS existing ON " +
      "existing.oid = to_regclass($1) " +
      "WHERE pointers.oid = to_regclass('iceberg_tables')",
    [cleanupTable],
  );
  return rows[0]?.managed === true;
}

export async function initializePostgresCleanup(
  client: PostgreSQLQueries,
): Promise<void> {
  await client.query(
    'LOCK TABLE iceberg_tables IN SHARE ROW EXCLUSIVE MODE',
  );
  const { rows } = await client.query(
    'SELECT quote_ident(ns.nspname) AS schema FROM pg_class AS pointers ' +
      'JOIN pg_namespace AS ns ON ns.oid = pointers.relnamespace ' +
      "WHERE pointers.oid = to_regclass('iceberg_tables')",
  );
  const schema = rows[0]?.schema;
  if (typeof schema !== 'string') {
    throw catalogError('INVALID_OPERATION', 'Catalog schema is missing');
  }
  await client.query(
    createCleanupTable.replace(cleanupTable, () => schema + '.' + cleanupTable),
  );
  if (!(await postgresCleanupExists(client))) {
    throw catalogError(
      'INVALID_OPERATION', 'PostgreSQL search path shadows the cleanup table',
    );
  }
}

export async function assertPostgresCleanupClaims(
  client: PostgreSQLQueries,
  keys: ReadonlySet<string>,
): Promise<void> {
  if (keys.size && (await client.query(
    heldCleanupClaim.replace('object_key = ?', 'object_key = ANY($1::text[])'),
    [[...keys]],
  )).rowCount) {
    throw metadataCleanupConflict();
  }
}

export async function queuePostgresMetadataCleanup(
  client: PostgreSQLQueries,
  candidates: readonly MetadataCleanupCandidate[],
): Promise<void> {
  for (const candidate of candidates) {
    await client.query(parameters(insertCleanupJob), candidate);
  }
}

export function postgresCleanupQueue(
  pool: PostgreSQLPool,
  catalog: string,
): CleanupQueue {
  const readPointers = async (client: PostgreSQLQueries) => cleanupPointers(
    (await client.query(
      'SELECT metadata_location, previous_metadata_location, ' +
      "to_jsonb(iceberg_tables)->>'iceberg_type' AS iceberg_type " +
      'FROM iceberg_tables UNION ALL ' +
      'SELECT metadata_location, previous_metadata_location, object_type ' +
      'AS iceberg_type FROM iceberg_catalog_deleted_tabulars ' +
      'ORDER BY metadata_location',
    )).rows,
  );
  return {
    async jobs(limit) {
      return cleanupJobs((await pool.query(parameters(selectCleanupJobs), [
        catalog, Date.now(), limit,
      ])).rows);
    },
    pointers: () => readPointers(pool),
    claim(key, file, previous) {
      return transaction(pool, async (client) => {
        await client.query('LOCK TABLE iceberg_tables IN SHARE MODE');
        await client.query(
          'LOCK TABLE iceberg_catalog_deleted_tabulars IN SHARE MODE',
        );
        if (!isDeepStrictEqual(await readPointers(client), previous)) {
          return false;
        }
        const { rowCount } = await client.query(parameters(claimCleanupJob), [
          file.version, file.lastModifiedMs, key,
        ]);
        return rowCount === 1;
      });
    },
    async complete(key) {
      await pool.query(parameters(completeCleanupJob), [key]);
    },
    async defer(key) {
      await pool.query(parameters(deferCleanupJob), [Date.now() + 30_000, key]);
    },
  };
}
