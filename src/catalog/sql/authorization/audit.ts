import { catalogError } from '../../errors.js';
import { isRecord } from '../../../metadata/schema/values.js';
import { parseAuthorizationAuditEvent } from '../../server/audit.js';
import type { IcebergRestAuthorizationAuditEvent } from '../../server/types.js';

export function readAuthorizationAuditRow(
  row: unknown,
  driver: 'postgres' | 'sqlite',
): IcebergRestAuthorizationAuditEvent {
  const timestampTypeValid = (value: unknown) =>
    driver === 'postgres'
      ? typeof value === 'string' || typeof value === 'number'
      : typeof value === 'number' || typeof value === 'bigint';
  if (
    !isRecord(row) ||
    typeof row.event_id !== 'string' || typeof row.catalog_id !== 'string' ||
    typeof row.principal_id !== 'string' || typeof row.action !== 'string' ||
    typeof row.outcome !== 'string' || typeof row.event_json !== 'string' ||
    !timestampTypeValid(row.occurred_at_ms)
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event',
    );
  }
  const occurredAt = Number(row.occurred_at_ms);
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
