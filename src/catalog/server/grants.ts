import { catalogError } from '../errors.js';
import { catalogPage, decodeCatalogPageToken } from '../sql/page-token.js';
import {
  normalizeAuthorizationResource,
  authorizationResourceKey,
  authorizationSubjectKey,
  decodeAuthorizationSubjectKey,
  validateIcebergRestGrant,
} from './authorization.js';
import type {
  IcebergRestAuthorizationGrantChanges,
  IcebergRestAuthorizationGrantPageQuery,
  IcebergRestGrant,
} from './types.js';

const maxGrantChanges = 100;
const maxGrantPageSize = 1000;

export function normalizeGrantChanges(
  changes: IcebergRestAuthorizationGrantChanges,
): IcebergRestAuthorizationGrantChanges {
  if (!changes || typeof changes !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant changes');
  }
  if (typeof changes.catalogId !== 'string' || !changes.catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant catalog ID');
  }
  const writesInput: unknown = changes.writes;
  const deletesInput: unknown = changes.deletes;
  if (
    !Array.isArray(writesInput) || !Array.isArray(deletesInput) ||
    changes.writes.length + changes.deletes.length > maxGrantChanges
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Grant changes must contain at most 100 entries',
    );
  }
  const writes = changes.writes.map((grant: IcebergRestGrant) => normalizeGrant(
    changes.catalogId,
    grant,
  ));
  const deletes = changes.deletes.map(
    (grant) => normalizeGrant(
      changes.catalogId,
      grant,
    ),
  );
  const keys = new Set(writes.map(grantKey));
  if (deletes.some((grant) => keys.has(grantKey(grant)))) {
    throw catalogError(
      'INVALID_ARGUMENT', 'A grant cannot be written and deleted together',
    );
  }
  return { catalogId: changes.catalogId, writes, deletes };
}

export function normalizeGrantPageQuery(
  query: IcebergRestAuthorizationGrantPageQuery,
): IcebergRestAuthorizationGrantPageQuery {
  if (!query || typeof query !== 'object') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant page query');
  }
  if (typeof query.catalogId !== 'string' || !query.catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant catalog ID');
  }
  if (
    typeof query.pageToken !== 'string' ||
    !Number.isSafeInteger(query.pageSize) || query.pageSize < 1 ||
    query.pageSize > maxGrantPageSize
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant page request');
  }
  const resource = normalizeAuthorizationResource(query.resource);
  return { ...query, resource };
}

export function grantPageScope(
  query: IcebergRestAuthorizationGrantPageQuery,
): string {
  return JSON.stringify([
    query.catalogId,
    authorizationResourceKey(query.resource),
  ]);
}

export function decodeGrantPageCursor(
  token: string,
  scope: string,
): { subjectKey: string; action: string } | undefined {
  const cursor = decodeCatalogPageToken(token, scope);
  if (cursor === undefined) {
    return;
  }
  let value: unknown;
  try {
    value = JSON.parse(cursor);
  } catch (cause) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant page token', {
      cause,
    });
  }
  if (
    !Array.isArray(value) || value.length !== 2 ||
    typeof value[0] !== 'string' || typeof value[1] !== 'string' ||
    !value[1] || value[1].length > 255
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant page token');
  }
  try {
    decodeAuthorizationSubjectKey(value[0]);
  } catch (cause) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid grant page token', {
      cause,
    });
  }
  return { subjectKey: value[0], action: value[1] };
}

export function authorizationGrantPage(
  grants: readonly IcebergRestGrant[],
  query: IcebergRestAuthorizationGrantPageQuery,
  scope: string,
) {
  return catalogPage(
    grants,
    query.pageSize,
    scope,
    (grant) => JSON.stringify([
      authorizationSubjectKey(grant.subject),
      grant.action,
    ]),
  );
}

function normalizeGrant(catalogId: string, grant: IcebergRestGrant) {
  validateIcebergRestGrant(grant);
  if (grant.catalogId !== catalogId) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Grant catalog ID does not match request',
    );
  }
  let subject: IcebergRestGrant['subject'];
  switch (grant.subject.type) {
    case 'principal':
      subject = { type: 'principal', id: grant.subject.id };
      break;
    case 'role':
      subject = { type: 'role', id: grant.subject.id };
      break;
    case 'catalog-role':
      subject = { type: 'catalog-role', id: grant.subject.id };
      break;
  }
  return {
    catalogId,
    subject,
    resource: normalizeAuthorizationResource(grant.resource),
    action: grant.action,
  };
}

function grantKey(grant: IcebergRestGrant): string {
  return JSON.stringify([
    grant.catalogId,
    authorizationSubjectKey(grant.subject),
    authorizationResourceKey(grant.resource),
    grant.action,
  ]);
}
