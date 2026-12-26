import { isDeepStrictEqual } from 'node:util';
import {
  claimCleanupJob,
  cleanupJobs,
  cleanupPointers,
  cleanupTable,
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
import { hasErrorCode } from '../../errors.js';
import { realpathSync } from 'node:fs';
import type { DatabaseSync } from 'node:sqlite';
import { resolve } from 'node:path';
import type { WritableFileIO } from '../../../io/files/file-io.js';

export {
  objectRelation, type CatalogObjectKind,
  type CatalogObjectKey,
} from '../catalog/identifiers.js';

export const { component, namespaceName, objectKey } =
  metastoreIdentifiers('SQLite');

export interface SQLiteCatalogOptions {
  warehouse: string | URL;
  fileIO?: WritableFileIO;
  name?: string;
  busyTimeoutMs?: number;
  strictNamespaces?: boolean;
  allowCrossNamespaceRegistration?: boolean;
  remoteMetadataCleanup?: 'managed';
}

export type {
  MetastoreCreateTableOptions as SQLiteCreateTableOptions,
  MetastoreViewCommitOptions as SQLiteViewCommitOptions,
  MetastoreViewResponse as SQLiteViewResponse,
} from '../types.js';

export type { MetastoreTransaction as SQLiteTransaction }
  from '../transactions/transaction.js';
export { SQLiteTransactionUnknownError } from '../../errors.js';

export function namespaceProperties(
  input: Readonly<Record<string, string>>,
): [string, string][] {
  return metastoreNamespaceProperties(
    input, 'SQLite catalog namespace property',
  );
}

export function sqliteBusy(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }
  if ('errcode' in error && typeof error.errcode === 'number') {
    const code = error.errcode & 0xff;
    return code === 5 || code === 6;
  }
  // Deno's node:sqlite omits the numeric SQLite result code.
  return hasErrorCode(error, 'ERR_SQLITE_ERROR') &&
    /^database(?: table| schema)? is locked(?:: .+)?$/u.test(error.message);
}

export function isSQLiteUniqueConflict(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const errorCode = 'errcode' in error ? error.errcode : undefined;
  if (errorCode === 1555 || errorCode === 2067) {
    return true;
  }
  const code = 'code' in error ? error.code : undefined;
  return typeof code === 'string' &&
    (code.includes('CONSTRAINT_UNIQUE') ||
      code.includes('CONSTRAINT_PRIMARYKEY'));
}

export function missingFile(error: unknown): boolean {
  return hasErrorCode(error, 'ENOENT');
}

export type StorageTransactionKey = string | DatabaseSync;

export const storageTransactions = new Map<StorageTransactionKey, {
  active?: DatabaseSync;
  completion?: Promise<unknown>;
}>();

export function storageTransactionKey(
  db: DatabaseSync,
  filename: string,
): StorageTransactionKey {
  const path = db.location?.();
  if (path === null || filename === ':memory:' || !filename) {
    return db;
  }
  try {
    return realpathSync(path ?? filename);
  } catch {
    return path ?? resolve(filename);
  }
}

export function sqliteCleanupExists(db: DatabaseSync): boolean {
  return db.prepare(
    'SELECT 1 FROM sqlite_schema WHERE type = ? AND name = ?',
  ).get('table', cleanupTable) !== undefined;
}

export function assertSQLiteCleanupClaims(
  db: DatabaseSync,
  keys: ReadonlySet<string>,
): void {
  if (!keys.size || !sqliteCleanupExists(db)) {
    return;
  }
  const claimed = db.prepare(heldCleanupClaim);
  for (const key of keys) {
    if (claimed.get(key)) {
      throw metadataCleanupConflict();
    }
  }
}

export function queueSQLiteMetadataCleanup(
  db: DatabaseSync,
  candidates: readonly MetadataCleanupCandidate[],
): void {
  if (candidates.length) {
    const enqueue = db.prepare(insertCleanupJob);
    for (const candidate of candidates) {
      enqueue.run(...candidate);
    }
  }
}

export function sqliteCleanupQueue(
  db: DatabaseSync,
  catalog: string,
  withTransaction: <T>(work: () => T) => T,
  hasRecordType: () => boolean,
): CleanupQueue {
  const readPointers = () => cleanupPointers(
    db.prepare(
      'SELECT metadata_location, previous_metadata_location, ' +
      (hasRecordType() ? 'iceberg_type' : 'NULL AS iceberg_type') +
      ' FROM iceberg_tables UNION ALL ' +
      'SELECT metadata_location, previous_metadata_location, object_type ' +
      'AS iceberg_type FROM iceberg_catalog_deleted_tabulars ' +
      'ORDER BY metadata_location',
    ).all(),
  );
  return {
    async jobs(limit) {
      return cleanupJobs(db.prepare(selectCleanupJobs).all(
        catalog, Date.now(), limit,
      ));
    },
    async pointers() {
      return readPointers();
    },
    async claim(key, file, previous) {
      return withTransaction(() => {
        if (!isDeepStrictEqual(readPointers(), previous)) {
          return false;
        }
        return db.prepare(claimCleanupJob)
          .run(file.version, file.lastModifiedMs, key).changes === 1;
      });
    },
    async complete(key) {
      db.prepare(completeCleanupJob).run(key);
    },
    async defer(key) {
      db.prepare(deferCleanupJob).run(Date.now() + 30_000, key);
    },
  };
}
