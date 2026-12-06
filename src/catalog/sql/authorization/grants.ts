import { catalogError } from '../../../errors.js';
import { isRecord } from '../../../metadata/schema/values.js';
import {
  decodeAuthorizationResourceKey,
  decodeAuthorizationSubjectKey,
} from '../../server/authorization.js';
import type { IcebergRestGrant } from '../../server/types.js';

export function readAuthorizationGrantRow(
  row: unknown,
  catalogId: string,
): IcebergRestGrant {
  if (
    !isRecord(row) ||
    typeof row.subject_key !== 'string' ||
    typeof row.resource_key !== 'string' || typeof row.action !== 'string'
  ) {
    throw catalogError(
      'INTERNAL_ERROR', 'Invalid stored catalog authorization grant',
    );
  }
  return {
    catalogId,
    subject: decodeAuthorizationSubjectKey(row.subject_key),
    resource: decodeAuthorizationResourceKey(row.resource_key),
    action: row.action,
  };
}
