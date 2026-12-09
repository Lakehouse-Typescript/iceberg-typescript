import { catalogError } from '../../../errors.js';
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
import { isPostgreSQLUniqueConflict, transaction } from '../database.js';
import type { PostgreSQLPool } from '../database.js';
import { readAuthorizationAuditRow } from '../../authorization/audit.js';
import {
  authorizationAuditSchemaStatements,
  authorizationAuditTable,
} from '../../authorization/schema.js';

const eventsTable = authorizationAuditTable;

/** Stores REST catalog authorization audit events in PostgreSQL. */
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
      for (const statement of authorizationAuditSchemaStatements('BIGINT')) {
        await client.query(statement);
      }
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
    const events = rows.map((row) =>
      readAuthorizationAuditRow(row, 'postgres')
    );
    const page = authorizationAuditPage(events, query, scope);
    return { events: page.values, nextPageToken: page.nextPageToken };
  }
}
