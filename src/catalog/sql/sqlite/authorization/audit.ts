import { fileURLToPath } from 'node:url';
import type { DatabaseSync } from 'node:sqlite';
import { catalogError } from '../../../errors.js';
import { isRecord } from '../../../../metadata/schema/values.js';
import {
  authorizationAuditPage,
  authorizationAuditScope,
  decodeAuthorizationAuditCursor,
  normalizeAuthorizationAuditEvent,
  normalizeAuthorizationAuditQuery,
  parseAuthorizationAuditEvent,
} from '../../../server/audit.js';
import type {
  IcebergRestAuthorizationAuditEvent,
  IcebergRestAuthorizationAuditPage,
  IcebergRestAuthorizationAuditQuery,
  IcebergRestAuthorizationAuditStore,
} from '../../../server/types.js';

const eventsTable = 'iceberg_rest_authorization_audit';
const defaultBusyTimeoutMs = 0;

export interface SQLiteRestAuthorizationAuditStoreOptions {
  busyTimeoutMs?: number;
}

export class SQLiteRestAuthorizationAuditStore
  implements IcebergRestAuthorizationAuditStore
{
  private constructor(private readonly db: DatabaseSync) {}

  static async open(
    database: string | URL,
    options: SQLiteRestAuthorizationAuditStoreOptions = {},
  ): Promise<SQLiteRestAuthorizationAuditStore> {
    const busyTimeoutMs = options.busyTimeoutMs ?? defaultBusyTimeoutMs;
    if (
      !Number.isSafeInteger(busyTimeoutMs) ||
      busyTimeoutMs < 0 || busyTimeoutMs > 0x7fffffff
    ) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Invalid SQLite audit busy timeout',
      );
    }
    const { DatabaseSync } = await import('node:sqlite');
    const filename = database instanceof URL
      ? fileURLToPath(database)
      : database;
    const db = new DatabaseSync(filename);
    try {
      db.exec('PRAGMA busy_timeout = ' + busyTimeoutMs);
      db.exec(
        `CREATE TABLE IF NOT EXISTS ${eventsTable} (` +
          'event_id TEXT PRIMARY KEY, catalog_id TEXT NOT NULL, ' +
          'occurred_at_ms INTEGER NOT NULL, principal_id TEXT NOT NULL, ' +
          'action TEXT NOT NULL, outcome TEXT NOT NULL, ' +
          'event_json TEXT NOT NULL);' +
          `CREATE INDEX IF NOT EXISTS ${eventsTable}_catalog_time ` +
          `ON ${eventsTable} ` +
          '(catalog_id, occurred_at_ms DESC, event_id DESC);' +
          `CREATE INDEX IF NOT EXISTS ${eventsTable}_principal_time ` +
          `ON ${eventsTable} ` +
          '(catalog_id, principal_id, occurred_at_ms DESC, event_id DESC);' +
          `CREATE INDEX IF NOT EXISTS ${eventsTable}_action_time ` +
          `ON ${eventsTable} ` +
          '(catalog_id, action, occurred_at_ms DESC, event_id DESC);',
      );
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
    const events = rows.map(readAuditRow);
    const page = authorizationAuditPage(events, query, scope);
    return { events: page.values, nextPageToken: page.nextPageToken };
  }

  close(): void {
    this.db.close();
  }
}

function readAuditRow(row: unknown): IcebergRestAuthorizationAuditEvent {
  if (!isRecord(row)) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  const eventId = row['event_id'];
  const catalogId = row['catalog_id'];
  const occurredAtValue = row['occurred_at_ms'];
  const principalId = row['principal_id'];
  const action = row['action'];
  const outcome = row['outcome'];
  const eventJson = row['event_json'];
  if (
    typeof eventId !== 'string' || typeof catalogId !== 'string' ||
    (typeof occurredAtValue !== 'number' &&
      typeof occurredAtValue !== 'bigint') ||
    typeof principalId !== 'string' || typeof action !== 'string' ||
    (outcome !== 'allowed' && outcome !== 'denied' && outcome !== 'error') ||
    typeof eventJson !== 'string'
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  const event = parseAuthorizationAuditEvent(eventJson);
  const occurredAt = Number(occurredAtValue);
  if (
    event.id !== eventId || event.catalogId !== catalogId ||
    event.occurredAt !== occurredAt ||
    event.principal.id !== principalId || event.action !== action ||
    event.outcome !== outcome
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  return event;
}

function isSQLiteUniqueConflict(error: unknown): boolean {
  if (!error || typeof error !== 'object' || !('code' in error)) {
    return false;
  }
  const code = error.code;
  return typeof code === 'string' &&
    (code.includes('CONSTRAINT_UNIQUE') ||
      code.includes('CONSTRAINT_PRIMARYKEY'));
}
