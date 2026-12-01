import { IcebergError } from '../../errors.js';
import type { TableMetadata } from '../../metadata/types.js';
import type { TableIdentifier } from '../types.js';
import { applyTableCommit } from '../rest/apply-commit.js';
import { applyTableCreateCommit } from '../rest/apply-create-commit.js';
import type { CommitRequirement, TableUpdate } from '../rest/commit-types.js';
import type { RestActionState, RestServerContext } from './types.js';
import {
  locationString,
  readJson,
  record,
} from './rest-protocol.js';
import { tableJsonResponse } from './rest-table-response.js';
import { runIdempotentMutation } from './rest-idempotency.js';

export async function commitTable(
  context: RestServerContext,
  request: Request,
  identifier: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  actionState.value = 'table.commit';
  const allowed = await context.options.authorize?.({
    request,
    action: actionState.value,
    namespace: identifier.namespace,
    identifier,
  });
  if (allowed === false) {
    throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
  }
  return runIdempotentMutation(context, actionState, async () => {
    const input = await readJson(request, context.maxRequestBytes);
    if (!Array.isArray(input.requirements) || !Array.isArray(input.updates)) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Expected commit requirements and updates',
      );
    }
    const requirements = input.requirements.map((value) =>
      record(value, 'commit requirement') as unknown as CommitRequirement,
    );
    const updates = input.updates.map((value) =>
      record(value, 'table update') as unknown as TableUpdate,
    );
    if (requirements.some((item) => item.type === 'assert-create')) {
      const metadata = applyTableCreateCommit(requirements, updates);
      await context.catalog.commitTableMetadataTransaction([{
        identifier,
        metadata,
      }], { signal: request.signal });
      const created = await context.catalog.loadTable(identifier, {
        signal: request.signal,
      });
      return tableJsonResponse(
        context,
        request,
        identifier,
        created.metadata as TableMetadata,
        created.metadataLocation,
      );
    }
    const table = await context.catalog.loadTable(identifier, {
      signal: request.signal,
    });
    const expected = locationString(table.metadataLocation);
    const updated = applyTableCommit(
      table.metadata as TableMetadata,
      requirements,
      updates,
    );
    const committed = await context.catalog.commitTableMetadata(
      identifier, expected, updated, { signal: request.signal },
    );
    return tableJsonResponse(
      context,
      request,
      identifier,
      committed.metadata,
      committed.metadataLocation,
    );
  });
}
