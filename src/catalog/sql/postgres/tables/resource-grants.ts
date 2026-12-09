import { authorizationResourceKey } from '../../../server/authorization.js';
import type { TableIdentifier } from '../../../types.js';
import {
  removePostgreSQLResourceGrants,
} from '../authorization/authorization.js';
import type { PostgreSQLQueries } from '../database.js';

export async function removePostgreSQLTableResourceGrants(
  client: PostgreSQLQueries,
  catalogId: string,
  identifier: TableIdentifier,
  enabled: boolean | undefined,
): Promise<void> {
  if (enabled) {
    await removePostgreSQLResourceGrants(
      client,
      catalogId,
      authorizationResourceKey({ type: 'table', identifier }),
    );
  }
}
