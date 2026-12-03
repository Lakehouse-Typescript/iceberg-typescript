import { catalogError } from '../../errors.js';
import { string } from '../../../metadata/schema/values.js';
import type { TableIdentifier } from '../../types.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../pagination/page-token.js';
import type { CatalogPageRequest } from '../pagination/page-token.js';

export type CatalogChangeEventType =
  | 'table.created'
  | 'table.metadata-committed'
  | 'table.renamed'
  | 'table.deleted'
  | 'view.created'
  | 'view.metadata-committed'
  | 'view.renamed'
  | 'view.deleted';

export interface CatalogChangeEventPrincipal {
  id: string;
}

export interface CatalogChangeEventRequest {
  id: string;
  method: string;
  path: string;
}

export interface CatalogChangeEvent {
  id: string;
  occurredAt: number;
  type: CatalogChangeEventType;
  identifier: TableIdentifier;
  previousIdentifier?: TableIdentifier;
  metadataLocation?: string;
  previousMetadataLocation?: string;
  principal?: CatalogChangeEventPrincipal;
  request?: CatalogChangeEventRequest;
}

export interface CatalogChangeEventPage {
  values: readonly CatalogChangeEvent[];
  nextPageToken: string | null;
}

export interface CatalogChangeEventPageOptions extends CatalogPageRequest {}

export interface CatalogChangeEventStore {
  listCatalogChangeEventsPage(
    options: CatalogChangeEventPageOptions,
  ): Promise<CatalogChangeEventPage> | CatalogChangeEventPage;
}

export const defaultCatalogChangeEventPageSize = 100;

const maximumPageSize = 1000;
const maximumDatabaseEventId = 9223372036854775807n;
const eventTypes = new Set<CatalogChangeEventType>([
  'table.created',
  'table.metadata-committed',
  'table.renamed',
  'table.deleted',
  'view.created',
  'view.metadata-committed',
  'view.renamed',
  'view.deleted',
]);

function isCatalogChangeEventType(
  value: string,
): value is CatalogChangeEventType {
  for (const eventType of eventTypes) {
    if (eventType === value) {
      return true;
    }
  }
  return false;
}

export function validateCatalogChangeEventPageOptions(
  options: CatalogChangeEventPageOptions,
): void {
  if (
    typeof options.pageToken !== 'string' ||
    !Number.isSafeInteger(options.pageSize) || options.pageSize < 1 ||
    options.pageSize > maximumPageSize
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid catalog change event page request',
    );
  }
  options.signal?.throwIfAborted();
}

export function catalogChangeEventScope(catalogName: string): string {
  return JSON.stringify([catalogName, 'catalog-change-events']);
}

export function decodeCatalogChangeEventCursor(
  pageToken: string,
  scope: string,
): string | undefined {
  const cursor = decodeCatalogPageToken(pageToken, scope);
  if (
    cursor !== undefined &&
    (!/^[1-9]\d*$/u.test(cursor) || BigInt(cursor) > maximumDatabaseEventId)
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid page token');
  }
  return cursor;
}

export function catalogChangeEventRow(
  row: Record<string, unknown>,
): CatalogChangeEvent {
  const id = eventId(row.event_id);
  const occurredAt = eventTimestamp(row.occurred_at_ms);
  const rawType = string(row.event_type, 'catalog change event type');
  if (!isCatalogChangeEventType(rawType)) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid catalog change event type',
    );
  }
  const namespace = string(row.table_namespace, 'event table namespace');
  const identifier: TableIdentifier = {
    namespace: namespace ? namespace.split('.') : [],
    name: string(row.table_name, 'event table name'),
  };
  const previousNamespace = optionalString(row.previous_table_namespace);
  const previousName = optionalString(row.previous_table_name);
  const metadataLocation = optionalString(row.metadata_location);
  const previousMetadataLocation = optionalString(
    row.previous_metadata_location,
  );
  if ((previousNamespace === undefined) !== (previousName === undefined)) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid previous catalog event identifier',
    );
  }
  return {
    id,
    occurredAt,
    type: rawType,
    identifier,
    ...(previousNamespace !== undefined && previousName !== undefined && {
      previousIdentifier: {
        namespace: previousNamespace ? previousNamespace.split('.') : [],
        name: previousName,
      },
    }),
    ...(metadataLocation !== undefined && { metadataLocation }),
    ...(previousMetadataLocation !== undefined && {
      previousMetadataLocation,
    }),
    ...catalogChangeEventAttribution(row),
  };
}

function catalogChangeEventAttribution(
  row: Record<string, unknown>,
): Pick<CatalogChangeEvent, 'principal' | 'request'> {
  const principalId = optionalString(row.principal_id);
  const requestId = optionalString(row.request_id);
  const requestMethod = optionalString(row.request_method);
  const requestPath = optionalString(row.request_path);
  const hasAttribution = principalId !== undefined ||
    requestId !== undefined || requestMethod !== undefined ||
    requestPath !== undefined;
  if (!hasAttribution) {
    return {};
  }
  if (
    principalId === undefined || requestId === undefined ||
    requestMethod === undefined || requestPath === undefined
  ) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid catalog change event attribution',
    );
  }
  return {
    principal: { id: principalId },
    request: {
      id: requestId,
      method: requestMethod,
      path: requestPath,
    },
  };
}

export function catalogChangeEventPage(
  rows: readonly Record<string, unknown>[],
  pageSize: number,
  scope: string,
): CatalogChangeEventPage {
  const events = rows.map(catalogChangeEventRow);
  const page = catalogPage(events, pageSize, scope, (event) => event.id);
  return { values: page.values, nextPageToken: page.nextPageToken };
}

function eventId(value: unknown): string {
  let id: string;
  if (typeof value === 'bigint' || typeof value === 'string') {
    id = value.toString();
  } else if (typeof value === 'number' && Number.isSafeInteger(value)) {
    id = value.toString();
  } else {
    throw catalogError(
      'INVALID_METADATA', 'Invalid catalog change event ID',
    );
  }
  if (!/^[1-9]\d*$/u.test(id) || BigInt(id) > maximumDatabaseEventId) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid catalog change event ID',
    );
  }
  return id;
}

function eventTimestamp(value: unknown): number {
  let timestamp: number;
  if (typeof value === 'bigint' || typeof value === 'string') {
    timestamp = Number(value);
  } else if (typeof value === 'number') {
    timestamp = value;
  } else {
    throw catalogError(
      'INVALID_METADATA', 'Invalid catalog change event timestamp',
    );
  }
  if (
    !Number.isSafeInteger(timestamp) || timestamp < 0 || timestamp > 8.64e15
  ) {
    throw catalogError(
      'INVALID_METADATA', 'Invalid catalog change event timestamp',
    );
  }
  return timestamp;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined || value === null) {
    return;
  }
  return string(value, 'catalog event value');
}
