import { IcebergError } from '../../errors.js';
import type { TableMetadata } from '../../metadata/types.js';
import { applyTableCommit } from '../rest/apply-commit.js';
import { applyTableCreateCommit } from '../rest/apply-create-commit.js';
import type { CommitRequirement, TableUpdate } from '../rest/commit-types.js';
import type { MetastoreTableMetadataChange } from '../sql/types.js';
import type { RestActionState, RestServerContext } from './types.js';
import {
  identifier,
  locationString,
  noContent,
  readJson,
  record,
} from './rest-protocol.js';
import { runIdempotentMutation } from './rest-idempotency.js';

async function authorizeCommit(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  identifierValue: MetastoreTableMetadataChange['identifier'],
): Promise<void> {
  actionState.value = 'table.commit';
  const allowed = await context.options.authorize?.({
    request,
    action: actionState.value,
    namespace: identifierValue.namespace,
    identifier: identifierValue,
  });
  if (allowed === false) {
    throw new IcebergError('ACCESS_DENIED', 'Catalog access denied');
  }
}

export async function commitTransaction(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  const tableChanges = input['table-changes'];
  if (!Array.isArray(tableChanges) || !tableChanges.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Expected at least one table change',
    );
  }
  const targets = tableChanges.map((value) => {
    const change = record(value, 'table change');
    return {
      change,
      identifier: identifier(change.identifier, context.separator),
    };
  });
  await Promise.all(targets.map(({ identifier: target }) =>
    authorizeCommit(context, request, actionState, target),
  ));
  return runIdempotentMutation(context, actionState, async () => {
    const commits = targets.map(({ change }) =>
      parseTableCommit(change, context.separator),
    );
    const changes = await Promise.all(commits.map(async (commit) => {
      if (commit.requirements.some((item) => item.type === 'assert-create')) {
        return {
          identifier: commit.identifier,
          metadata: applyTableCreateCommit(
            commit.requirements,
            commit.updates,
          ),
        };
      }
      const table = await context.catalog.loadTable(commit.identifier, {
        signal: request.signal,
      });
      return {
        identifier: commit.identifier,
        expectedMetadataLocation: locationString(table.metadataLocation),
        metadata: applyTableCommit(
          table.metadata as TableMetadata,
          commit.requirements,
          commit.updates,
        ),
      };
    }));
    await context.catalog.commitTableMetadataTransaction(changes, {
      signal: request.signal,
    });
    return noContent();
  });
}

function parseTableCommit(value: unknown, separator: string): {
  identifier: MetastoreTableMetadataChange['identifier'];
  requirements: CommitRequirement[];
  updates: TableUpdate[];
} {
  const change = record(value, 'table change');
  if (
    !Array.isArray(change.requirements) ||
    !Array.isArray(change.updates)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Expected commit requirements and updates',
    );
  }
  return {
    identifier: identifier(change.identifier, separator),
    requirements: change.requirements.map((value) =>
      record(value, 'commit requirement') as unknown as CommitRequirement,
    ),
    updates: change.updates.map((value) =>
      record(value, 'table update') as unknown as TableUpdate,
    ),
  };
}
