import { requiredValue } from '../../../../required-value.js';
import { catalogLocalCommitUnknownError } from '../../../errors.js';
import { transaction } from '../database.js';
import type {
  PostgreSQLClient,
  PostgreSQLPool,
} from '../database.js';

export interface PostgreSQLNamespaceChangeOptions {
  metadataLocation?: string;
  lockMode?: 'shared' | 'exclusive';
  signal?: AbortSignal;
  hierarchical?: boolean;
  rootLockInWork?: boolean;
  eventContextInWork?: boolean;
}

export function changePostgreSQLNamespace<T>(
  pool: PostgreSQLPool,
  catalogName: string,
  namespaceNames: readonly string[],
  work: (client: PostgreSQLClient) => Promise<T>,
  options: PostgreSQLNamespaceChangeOptions = {},
): Promise<T> {
  const {
    metadataLocation,
    lockMode = 'exclusive',
    signal,
    hierarchical = false,
    rootLockInWork = false,
  } = options;
  const roots = [...new Set(namespaceNames.map((name) =>
    requiredValue(name.split('.')[0], 'PostgreSQL namespace root')
  ))].sort();
  const useRootLockForExactNamespace = hierarchical &&
    lockMode === 'exclusive' &&
    namespaceNames.every((name) => !name.includes('.'));
  if (rootLockInWork && !useRootLockForExactNamespace) {
    throw new TypeError(
      'An inline PostgreSQL namespace lock requires an exact top-level ' +
        'namespace change',
    );
  }
  const rootLockFunction = lockMode === 'shared' ||
    (hierarchical && !useRootLockForExactNamespace)
    ? 'pg_advisory_xact_lock_shared'
    : 'pg_advisory_xact_lock';
  return transaction(
    pool,
    async (client) => {
      if (!rootLockInWork) {
        for (const root of roots) {
          signal?.throwIfAborted();
          await client.query(
            `SELECT ${rootLockFunction}(` +
              "hashtext('Iceberg JDBC namespace changes'), " +
              "hashtext(current_schema() || '.' || $1 || '.' || $2))",
            [catalogName, root],
          );
        }
      }
      if (hierarchical) {
        const locks = new Map<string, 'shared' | 'exclusive'>();
        for (const name of namespaceNames) {
          const parts = name.split('.');
          for (let length = 1; length <= parts.length; length += 1) {
            const prefix = parts.slice(0, length).join('.');
            const mode = length === parts.length ? lockMode : 'shared';
            if (mode === 'exclusive' || !locks.has(prefix)) {
              locks.set(prefix, mode);
            }
          }
        }
        const orderedLocks = [...locks].sort(([left], [right]) => {
          if (left < right) {
            return -1;
          }
          if (left > right) {
            return 1;
          }
          return 0;
        });
        for (const [name, mode] of orderedLocks) {
          if (useRootLockForExactNamespace) {
            continue;
          }
          signal?.throwIfAborted();
          const lockFunction = mode === 'shared'
            ? 'pg_advisory_xact_lock_shared'
            : 'pg_advisory_xact_lock';
          await client.query(
            `SELECT ${lockFunction}(` +
              "hashtext('Iceberg JDBC namespace changes'), " +
              "hashtext(current_schema() || '.' || $1 || " +
              "'.namespace.' || $2))",
            [catalogName, name],
          );
        }
      }
      signal?.throwIfAborted();
      return work(client);
    },
    metadataLocation === undefined
      ? undefined
      : (cause) => catalogLocalCommitUnknownError(metadataLocation, cause),
    signal,
    options.eventContextInWork === undefined
      ? undefined
      : { eventContextInWork: options.eventContextInWork },
  );
}
