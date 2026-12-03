import { catalogError } from '../../../errors.js';
import type { TableIdentifier } from '../../../types.js';
import { applyTableCommit } from '../../../rest/apply-commit.js';
import { applyTableCreateCommit } from '../../../rest/apply-create-commit.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import {
  hasFileBearingUpdate,
  hasCreateRequirement,
  parseCommitRequirement,
  parseTableUpdate,
} from '../commit/parsing.js';
import {
  authorizeRestRequest,
  locationString,
  readJson,
} from '../transport/protocol.js';
import {
  authorizeVendedCredentialAccess,
  tableJsonResponse,
} from './response.js';
import { runIdempotentMutation } from '../transport/idempotency.js';
import { authorizeStorageWrite } from '../storage/access.js';

export async function commitTable(
  context: RestServerContext,
  request: Request,
  identifier: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  const action = hasCreateRequirement(input.requirements)
    ? 'table.create'
    : 'table.commit';
  await authorizeRestRequest(context, request, actionState, action, {
    namespace: identifier.namespace,
    identifier,
  });
  if (hasFileBearingUpdate(input.updates)) {
    await authorizeStorageWrite(context, request, actionState, identifier);
    actionState.value = action;
  }
  const credentialAccess = await authorizeVendedCredentialAccess(
    context, request, actionState, identifier,
  );
  return runIdempotentMutation(context, actionState, async () => {
    if (!Array.isArray(input.requirements) || !Array.isArray(input.updates)) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Expected commit requirements and updates',
      );
    }
    const rawRequirements: unknown[] = input.requirements;
    const rawUpdates: unknown[] = input.updates;
    const requirements = rawRequirements.map(parseCommitRequirement);
    const updates = rawUpdates.map(parseTableUpdate);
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
        actionState,
        identifier,
        created.metadata,
        created.metadataLocation,
        credentialAccess,
      );
    }
    const table = await context.catalog.loadTable(identifier, {
      signal: request.signal,
    });
    const expected = locationString(table.metadataLocation);
    const updated = applyTableCommit(
      table.metadata,
      requirements,
      updates,
    );
    const committed = await context.catalog.commitTableMetadata(
      identifier, expected, updated, { signal: request.signal },
    );
    return tableJsonResponse(
      context,
      request,
      actionState,
      identifier,
      committed.metadata,
      committed.metadataLocation,
      credentialAccess,
    );
  });
}
