import { catalogError } from '../errors.js';
import { isRecord } from '../../metadata/schema/values.js';
import {
  catalogPage,
  decodeCatalogPageToken,
} from '../sql/pagination/page-token.js';
import type {
  IcebergRestAuthorizationAuditEvent,
  IcebergRestAuthorizationAuditQuery,
} from './types.js';
import {
  authorizationCheckKeys,
  copyAuthorizationResource,
} from './authorization.js';

const maxAuditPageSize = 1000;

export function normalizeAuthorizationAuditQuery(
  query: IcebergRestAuthorizationAuditQuery,
): IcebergRestAuthorizationAuditQuery {
  if (typeof query.catalogId !== 'string' || !query.catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid audit catalog ID');
  }
  if (
    typeof query.pageToken !== 'string' ||
    !Number.isSafeInteger(query.pageSize) || query.pageSize < 1 ||
    query.pageSize > maxAuditPageSize
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid authorization audit page request',
    );
  }
  const principalId = optionalFilter(query.principalId, 'audit principal ID');
  const action = optionalFilter(query.action, 'audit action');
  if (
    query.outcome !== undefined && query.outcome !== 'allowed' &&
    query.outcome !== 'denied' && query.outcome !== 'error'
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid audit outcome');
  }
  return {
    ...query,
    ...(principalId !== undefined && { principalId }),
    ...(action !== undefined && { action }),
  };
}

export function validateAuthorizationAuditEvent(
  event: unknown,
): asserts event is IcebergRestAuthorizationAuditEvent {
  if (
    !isAuditEvent(event)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid authorization audit event',
    );
  }
  authorizationCheckKeys({
    catalogId: event.catalogId,
    principal: event.principal,
    action: event.action,
    resources: event.resources,
  });
}

export function normalizeAuthorizationAuditEvent(
  event: unknown,
): IcebergRestAuthorizationAuditEvent {
  validateAuthorizationAuditEvent(event);
  return {
    id: event.id,
    occurredAt: event.occurredAt,
    catalogId: event.catalogId,
    ...(event.projectId !== undefined && { projectId: event.projectId }),
    ...(event.warehouseId !== undefined && { warehouseId: event.warehouseId }),
    principal: {
      id: event.principal.id,
      ...(event.principal.roles !== undefined && {
        roles: [...event.principal.roles],
      }),
    },
    action: event.action,
    resources: event.resources.map(copyAuthorizationResource),
    outcome: event.outcome,
  };
}

export function parseAuthorizationAuditEvent(
  value: string,
): IcebergRestAuthorizationAuditEvent {
  let event: unknown;
  try {
    event = JSON.parse(value);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event', { cause },
    );
  }
  try {
    return normalizeAuthorizationAuditEvent(event);
  } catch (cause) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored authorization audit event', { cause },
    );
  }
}

export function authorizationAuditScope(
  query: IcebergRestAuthorizationAuditQuery,
): string {
  return JSON.stringify([
    query.catalogId,
    query.principalId ?? null,
    query.action ?? null,
    query.outcome ?? null,
  ]);
}

export function decodeAuthorizationAuditCursor(
  token: string,
  scope: string,
): { occurredAt: number; id: string } | undefined {
  const cursor = decodeCatalogPageToken(token, scope);
  if (cursor === undefined) {
    return;
  }
  let value: unknown;
  try {
    value = JSON.parse(cursor);
  } catch (cause) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid audit page token', {
      cause,
    });
  }
  const parts = unknownArray(value);
  const occurredAt = parts?.[0];
  const id = parts?.[1];
  if (
    !parts || parts.length !== 2 || typeof occurredAt !== 'number' ||
    !Number.isSafeInteger(occurredAt) || occurredAt < 0 ||
    typeof id !== 'string' || !uuidPattern.test(id)
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid audit page token');
  }
  return { occurredAt, id };
}

export function authorizationAuditPage(
  events: readonly IcebergRestAuthorizationAuditEvent[],
  query: IcebergRestAuthorizationAuditQuery,
  scope: string,
) {
  return catalogPage(
    events,
    query.pageSize,
    scope,
    (event) => JSON.stringify([event.occurredAt, event.id]),
  );
}

export function authorizationAuditEventJson(
  event: IcebergRestAuthorizationAuditEvent,
): Record<string, unknown> {
  const normalized = normalizeAuthorizationAuditEvent(event);
  return {
    'event-id': normalized.id,
    'occurred-at': new Date(normalized.occurredAt).toISOString(),
    'catalog-id': normalized.catalogId,
    ...(normalized.projectId !== undefined && {
      'project-id': normalized.projectId,
    }),
    ...(normalized.warehouseId !== undefined && {
      'warehouse-id': normalized.warehouseId,
    }),
    principal: {
      id: normalized.principal.id,
      ...(normalized.principal.roles !== undefined && {
        roles: [...normalized.principal.roles],
      }),
    },
    action: normalized.action,
    resources: normalized.resources,
    outcome: normalized.outcome,
  };
}

function optionalFilter(value: string | undefined, label: string) {
  if (value === undefined) {
    return;
  }
  if (typeof value !== 'string' || !value.trim() || value.length > 255) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid ' + label);
  }
  return value;
}

const uuidPattern =
  /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/iu;

function isAuditEvent(
  value: unknown,
): value is IcebergRestAuthorizationAuditEvent {
  if (!isRecord(value)) {
    return false;
  }
  const { id, occurredAt, catalogId, action, outcome } = value;
  const projectId = value['projectId'];
  const warehouseId = value['warehouseId'];
  return typeof id === 'string' && uuidPattern.test(id) &&
    typeof occurredAt === 'number' && Number.isSafeInteger(occurredAt) &&
    occurredAt >= 0 && occurredAt <= 8.64e15 &&
    typeof catalogId === 'string' && Boolean(catalogId.trim()) &&
    (projectId === undefined || typeof projectId === 'string' &&
      Boolean(projectId.trim())) &&
    (warehouseId === undefined || typeof warehouseId === 'string' &&
      Boolean(warehouseId.trim())) &&
    typeof action === 'string' && Boolean(action.trim()) &&
    action.length <= 255 &&
    (outcome === 'allowed' || outcome === 'denied' || outcome === 'error') &&
    isAuditPrincipal(value['principal']) &&
    isAuditResources(value['resources']);
}

function isAuditPrincipal(
  value: unknown,
): value is IcebergRestAuthorizationAuditEvent['principal'] {
  if (!isRecord(value)) {
    return false;
  }
  const id = value['id'];
  const roles = value['roles'];
  return typeof id === 'string' && Boolean(id.trim()) &&
    (roles === undefined || (
      unknownArray(roles)?.every((role: unknown) =>
        typeof role === 'string' && Boolean(role.trim())
      ) ?? false
    ));
}

function isAuditResources(
  value: unknown,
): value is readonly IcebergRestAuthorizationAuditEvent['resources'][number][] {
  const resources = unknownArray(value);
  return resources !== undefined && resources.length <= 256 &&
    resources.every(isAuditResource);
}

function isAuditResource(
  value: unknown,
): value is IcebergRestAuthorizationAuditEvent['resources'][number] {
  if (!isRecord(value)) {
    return false;
  }
  const type = value['type'];
  if (type === 'catalog') {
    return true;
  }
  if (type === 'namespace') {
    return isStringArray(value['namespace']);
  }
  if (type === 'table' || type === 'view' || type === 'function') {
    const identifier = value['identifier'];
    return isRecord(identifier) &&
      isStringArray(identifier['namespace']) &&
      typeof identifier['name'] === 'string' &&
      Boolean(identifier['name'].trim());
  }
  return false;
}

function isStringArray(value: unknown): value is string[] {
  return unknownArray(value)?.every((part: unknown) =>
    typeof part === 'string'
  ) ?? false;
}

function unknownArray(value: unknown): unknown[] | undefined {
  if (!Array.isArray(value)) {
    return;
  }
  const items: unknown[] = value;
  return items;
}
