import { catalogError } from '../../../errors.js';
import { applyTableCommit } from '../../../rest/apply-commit.js';
import { applyTableCreateCommit } from '../../../rest/apply-create-commit.js';
import type {
  CommitRequirement, TableUpdate,
} from '../../../rest/commit-types.js';
import type { MetastoreTableMetadataChange } from '../../../sql/types.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import {
  hasFileBearingUpdate,
  hasCreateRequirement,
  parseCommitRequirement,
  parseTableUpdate,
} from '../commit/parsing.js';
import {
  authorizeRestRequest,
  identifier,
  locationString,
  noContent,
  readJson,
  record,
} from '../transport/protocol.js';
import { runIdempotentMutation } from '../transport/idempotency.js';
import { authorizeStorageWrite } from '../storage/access.js';

async function authorizeCommit(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  identifierValue: MetastoreTableMetadataChange['identifier'],
  action: string,
): Promise<void> {
  await authorizeRestRequest(
    context, request, actionState, action, {
      namespace: identifierValue.namespace,
      identifier: identifierValue,
    },
  );
}

export async function commitTransaction(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  const tableChanges = input['table-changes'];
  if (!Array.isArray(tableChanges) || !tableChanges.length) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Expected at least one table change',
    );
  }
  const rawChanges: unknown[] = tableChanges;
  const targets = rawChanges.map((value) => {
    const change = record(value, 'table change');
    return {
      change,
      identifier: identifier(change.identifier, context.separator),
    };
  });
  for (const { change, identifier: target } of targets) {
    const action = hasCreateRequirement(change.requirements)
      ? 'table.create'
      : 'table.commit';
    await authorizeCommit(context, request, actionState, target, action);
    if (hasFileBearingUpdate(change.updates)) {
      await authorizeStorageWrite(context, request, actionState, target);
      actionState.value = action;
    }
  }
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
          table.metadata,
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
    throw catalogError(
      'INVALID_ARGUMENT', 'Expected commit requirements and updates',
    );
  }
  return {
    identifier: identifier(change.identifier, separator),
    requirements: change.requirements.map(parseCommitRequirement),
    updates: change.updates.map(parseTableUpdate),
  };
}
