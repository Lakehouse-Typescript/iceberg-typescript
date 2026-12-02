import { catalogError } from '../errors.js';
import {
  authorizationAuditEventJson,
  normalizeAuthorizationAuditQuery,
} from './audit.js';
import type {
  IcebergRestAuthorizationAuditQuery,
  IcebergRestAuthorizationAuditStore,
} from './types.js';
import {
  jsonResponse,
} from './management-wire.js';

export type AuthorizeAuditRead = (
  request: Request,
  query: IcebergRestAuthorizationAuditQuery,
) => Promise<void>;

export async function routeAudit(
  options: { auditStore?: IcebergRestAuthorizationAuditStore },
  request: Request,
  method: string,
  parts: string[],
  setAction: () => void,
  authorize: AuthorizeAuditRead,
): Promise<Response | undefined> {
  if (parts.length !== 1 || parts[0] !== 'audit-events' || method !== 'GET') {
    return;
  }
  setAction();
  if (!options.auditStore) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Authorization audit storage is not configured',
    );
  }
  const url = new URL(request.url);
  const outcome = parseAuditOutcome(url.searchParams.get('outcome'));
  const principalId = url.searchParams.get('principalId') ?? undefined;
  const action = url.searchParams.get('action') ?? undefined;
  const query = normalizeAuthorizationAuditQuery({
    catalogId: url.searchParams.get('catalogId') ?? '',
    ...(principalId !== undefined && { principalId }),
    ...(action !== undefined && { action }),
    ...(outcome !== undefined && { outcome }),
    pageToken: url.searchParams.get('pageToken') ?? '',
    pageSize: parseAuditPageSize(url.searchParams.get('pageSize')),
  });
  await authorize(request, query);
  const page = await options.auditStore.list(query);
  return jsonResponse({
    'authorization-events': page.events.map(authorizationAuditEventJson),
    'next-page-token': page.nextPageToken,
  });
}

function parseAuditPageSize(value: string | null): number {
  if (value === null) {
    return 100;
  }
  if (!/^\d+$/u.test(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid audit page size');
  }
  return Number(value);
}

function parseAuditOutcome(
  value: string | null,
): IcebergRestAuthorizationAuditQuery['outcome'] {
  if (value === null) {
    return;
  }
  if (value === 'allowed' || value === 'denied' || value === 'error') {
    return value;
  }
  throw catalogError('INVALID_ARGUMENT', 'Invalid audit outcome');
}
