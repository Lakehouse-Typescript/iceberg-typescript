import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import { isSQLiteUniqueConflict } from '../database.js';
import {
  defaultSQLiteBusyTimeoutMs,
  openSQLiteDatabase,
  validateSQLiteBusyTimeout,
} from '../open.js';
import {
  authorizationAuditPage,
  authorizationAuditScope,
  decodeAuthorizationAuditCursor,
  normalizeAuthorizationAuditEvent,
  normalizeAuthorizationAuditQuery,
} from '../../../server/audit.js';
import type {
  IcebergRestAuthorizationAuditEvent,
  IcebergRestAuthorizationAuditPage,
  IcebergRestAuthorizationAuditQuery,
  IcebergRestAuthorizationAuditStore,
} from '../../../server/types.js';
import { readAuthorizationAuditRow } from '../../authorization/audit.js';
import {
  authorizationAuditSchemaStatements,
  authorizationAuditTable,
} from '../../authorization/schema.js';

const eventsTable = authorizationAuditTable;

export interface SQLiteRestAuthorizationAuditStoreOptions {
  busyTimeoutMs?: number;
}

/** Stores REST catalog authorization audit events in SQLite. */
export class SQLiteRestAuthorizationAuditStore
  implements IcebergRestAuthorizationAuditStore
{
  private constructor(private readonly db: DatabaseSync) {}

  static async open(
    database: string | URL,
    options: SQLiteRestAuthorizationAuditStoreOptions = {},
  ): Promise<SQLiteRestAuthorizationAuditStore> {
    const busyTimeoutMs = validateSQLiteBusyTimeout(
      options.busyTimeoutMs ?? defaultSQLiteBusyTimeoutMs,
      'audit',
    );
    const { db } = await openSQLiteDatabase(database);
    try {
      db.exec('PRAGMA busy_timeout = ' + busyTimeoutMs);
      db.exec(authorizationAuditSchemaStatements('INTEGER').join(';'));
      return new SQLiteRestAuthorizationAuditStore(db);
    } catch (error) {
      db.close();
      throw error;
    }
  }

  async record(event: IcebergRestAuthorizationAuditEvent): Promise<void> {
    const normalized = normalizeAuthorizationAuditEvent(event);
    try {
      this.db.prepare(
        `INSERT INTO ${eventsTable} (` +
          'event_id, catalog_id, occurred_at_ms, principal_id, action, ' +
          'outcome, event_json) VALUES (?, ?, ?, ?, ?, ?, ?)',
      ).run(
        normalized.id,
        normalized.catalogId,
        normalized.occurredAt,
        normalized.principal.id,
        normalized.action,
        normalized.outcome,
        JSON.stringify(normalized),
      );
    } catch (error) {
      if (isSQLiteUniqueConflict(error)) {
        throw catalogError(
          'CATALOG_ALREADY_EXISTS', 'Audit event ID already exists',
          { cause: error },
        );
      }
      throw error;
    }
  }

  async list(
    input: IcebergRestAuthorizationAuditQuery,
  ): Promise<IcebergRestAuthorizationAuditPage> {
    const query = normalizeAuthorizationAuditQuery(input);
    const scope = authorizationAuditScope(query);
    const cursor = decodeAuthorizationAuditCursor(query.pageToken, scope);
    const clauses = ['catalog_id = ?'];
    const values: (string | number)[] = [query.catalogId];
    if (query.principalId !== undefined) {
      clauses.push('principal_id = ?');
      values.push(query.principalId);
    }
    if (query.action !== undefined) {
      clauses.push('action = ?');
      values.push(query.action);
    }
    if (query.outcome !== undefined) {
      clauses.push('outcome = ?');
      values.push(query.outcome);
    }
    if (cursor) {
      clauses.push(
        '(occurred_at_ms < ? OR ' +
          '(occurred_at_ms = ? AND event_id < ?))',
      );
      values.push(cursor.occurredAt, cursor.occurredAt, cursor.id);
    }
    const rows: unknown[] = this.db.prepare(
      'SELECT event_id, catalog_id, occurred_at_ms, principal_id, ' +
        'action, outcome, event_json FROM ' + eventsTable +
        ' WHERE ' + clauses.join(' AND ') +
        ' ORDER BY occurred_at_ms DESC, event_id DESC LIMIT ?',
    ).all(...values, query.pageSize + 1);
    const events = rows.map((row) => readAuthorizationAuditRow(row, 'sqlite'));
    const page = authorizationAuditPage(events, query, scope);
    return { events: page.values, nextPageToken: page.nextPageToken };
  }

  close(): void {
    this.db.close();
  }
}
