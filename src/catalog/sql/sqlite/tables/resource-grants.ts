import { authorizationResourceKey } from '../../../server/authorization.js';
import type { TableIdentifier } from '../../../types.js';
import {
  removeSQLiteResourceGrants,
} from '../authorization/authorization.js';
import type { DatabaseSync } from 'node:sqlite';

export function removeSQLiteTableResourceGrants(
  db: DatabaseSync,
  catalogId: string,
  identifier: TableIdentifier,
  enabled: boolean | undefined,
): void {
  if (enabled) {
    removeSQLiteResourceGrants(
      db,
      catalogId,
      authorizationResourceKey({ type: 'table', identifier }),
    );
  }
}
