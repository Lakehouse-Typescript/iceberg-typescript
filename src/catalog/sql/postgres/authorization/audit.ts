import { catalogError } from '../../../errors.js';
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
import { transaction } from '../database.js';
import type { PostgreSQLPool } from '../database.js';

const eventsTable = 'iceberg_rest_authorization_audit';

export class PostgreSQLRestAuthorizationAuditStore
  implements IcebergRestAuthorizationAuditStore
{
  private constructor(private readonly pool: PostgreSQLPool) {}

  static async open(
    pool: PostgreSQLPool,
  ): Promise<PostgreSQLRestAuthorizationAuditStore> {
    await transaction(pool, async (client) => {
      await client.query(
        "SELECT pg_advisory_xact_lock(hashtext('Iceberg auth audit'), " +
          'hashtext(current_schema()))',
      );
      await client.query(
        `CREATE TABLE IF NOT EXISTS ${eventsTable} (` +
          'event_id TEXT PRIMARY KEY, catalog_id TEXT NOT NULL, ' +
          'occurred_at_ms BIGINT NOT NULL, principal_id TEXT NOT NULL, ' +
          'action TEXT NOT NULL, outcome TEXT NOT NULL, ' +
          'event_json TEXT NOT NULL)',
      );
      await client.query(
        `CREATE INDEX IF NOT EXISTS ${eventsTable}_catalog_time ` +
          `ON ${eventsTable} (catalog_id, occurred_at_ms DESC, event_id DESC)`,
      );
      await client.query(
        `CREATE INDEX IF NOT EXISTS ${eventsTable}_principal_time ` +
          `ON ${eventsTable} ` +
          '(catalog_id, principal_id, occurred_at_ms DESC, event_id DESC)',
      );
      await client.query(
        `CREATE INDEX IF NOT EXISTS ${eventsTable}_action_time ` +
          `ON ${eventsTable} ` +
          '(catalog_id, action, occurred_at_ms DESC, event_id DESC)',
      );
    });
    return new PostgreSQLRestAuthorizationAuditStore(pool);
  }

  async record(event: IcebergRestAuthorizationAuditEvent): Promise<void> {
    const normalized = normalizeAuthorizationAuditEvent(event);
    try {
      await this.pool.query(
        `INSERT INTO ${eventsTable} (` +
          'event_id, catalog_id, occurred_at_ms, principal_id, action, ' +
          'outcome, event_json) VALUES ($1, $2, $3, $4, $5, $6, $7)',
        [
          normalized.id,
          normalized.catalogId,
          normalized.occurredAt,
          normalized.principal.id,
          normalized.action,
          normalized.outcome,
          JSON.stringify(normalized),
        ],
      );
    } catch (error) {
      if (isPostgreSQLUniqueConflict(error)) {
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
    const clauses = ['catalog_id = $1'];
    const values: unknown[] = [query.catalogId];
    const add = (column: string, value: unknown) => {
      values.push(value);
      clauses.push(column + ' = $' + values.length);
    };
    if (query.principalId !== undefined) {
      add('principal_id', query.principalId);
    }
    if (query.action !== undefined) {
      add('action', query.action);
    }
    if (query.outcome !== undefined) {
      add('outcome', query.outcome);
    }
    if (cursor) {
      const occurredAtIndex = values.length + 1;
      values.push(cursor.occurredAt, cursor.occurredAt, cursor.id);
      clauses.push(
        '(occurred_at_ms < $' + occurredAtIndex + ' OR ' +
          '(occurred_at_ms = $' + (occurredAtIndex + 1) +
          ' AND event_id < $' + (occurredAtIndex + 2) + '))',
      );
    }
    values.push(query.pageSize + 1);
    const { rows } = await this.pool.query(
      'SELECT event_id, catalog_id, occurred_at_ms, principal_id, ' +
        'action, outcome, event_json FROM ' + eventsTable +
        ' WHERE ' + clauses.join(' AND ') +
        ' ORDER BY occurred_at_ms DESC, event_id DESC LIMIT $' + values.length,
      values,
    );
    const events = rows.map(readAuditRow);
    const page = authorizationAuditPage(events, query, scope);
    return { events: page.values, nextPageToken: page.nextPageToken };
  }
}

function readAuditRow(
  row: Record<string, unknown>,
): IcebergRestAuthorizationAuditEvent {
  if (
    typeof row.event_id !== 'string' || typeof row.catalog_id !== 'string' ||
    typeof row.principal_id !== 'string' || typeof row.action !== 'string' ||
    typeof row.outcome !== 'string' || typeof row.event_json !== 'string'
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  const occurredAt = typeof row.occurred_at_ms === 'string'
    ? Number(row.occurred_at_ms)
    : row.occurred_at_ms;
  if (!Number.isSafeInteger(occurredAt)) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  const event = parseAuthorizationAuditEvent(row.event_json);
  if (
    event.id !== row.event_id || event.catalogId !== row.catalog_id ||
    event.occurredAt !== occurredAt ||
    event.principal.id !== row.principal_id ||
    event.action !== row.action || event.outcome !== row.outcome
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  return event;
}

function isPostgreSQLUniqueConflict(error: unknown): boolean {
  if (!error || typeof error !== 'object' || !('code' in error)) {
    return false;
  }
  return error.code === '23505';
}
