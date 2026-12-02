import { checkCommitStatus } from '../../commit/status.js';
import type { CommitStatusPolicy } from '../../commit/status.js';
import {
  isRestCommitConflict,
  RestCatalogError,
  RestCommitUnknownError,
  RestInvalidJsonError,
  restCatalogError,
  restCommitUnknownError,
  restInvalidJsonError,
} from '../errors.js';

export {
  isRestCommitConflict,
  RestCatalogError,
  RestCommitUnknownError,
  RestInvalidJsonError,
  restCatalogError,
  restCommitUnknownError,
  restInvalidJsonError,
};
export type { RestErrorOperation } from '../errors.js';

export async function confirmRestCommit<Table>(
  publish: () => Promise<Table>,
  confirmation: {
    policy: CommitStatusPolicy;
    signal?: AbortSignal | undefined;
    refresh: (signal: AbortSignal) => Promise<Table>;
    matches: (table: Table) => boolean;
    matchesReceipt?: (table: Table) => boolean;
    referencesStagedFiles?: (table: Table) => boolean;
    message: string;
  },
): Promise<Table> {
  const {
    policy,
    signal: cancellation,
    refresh,
    matches,
    matchesReceipt = matches,
    referencesStagedFiles,
    message,
  } = confirmation;
  try {
    const response = await publish();
    try {
      if (matches(response)) {
        return response;
      }
    } catch (error) {
      throw restCommitUnknownError(message, error);
    }
    throw restCommitUnknownError(message, undefined);
  } catch (error) {
    if (referencesStagedFiles && isRestCommitConflict(error)) {
      const observed = await checkCommitStatus(policy, async (signal) => {
        const table = await refresh(signal);
        return {
          table,
          committed: matchesReceipt(table),
          referenced: referencesStagedFiles(table),
        };
      }, cancellation);
      if ('value' in observed) {
        if (observed.value.committed) {
          return observed.value.table;
        }
        if (!observed.value.referenced) {
          throw error;
        }
      }
      throw restCommitUnknownError(message, error);
    }
    if (!(error instanceof RestCommitUnknownError)) {
      throw error;
    }
    const observed = await checkCommitStatus(policy, async (signal) => {
      const table = await refresh(signal);
      if (matchesReceipt(table)) {
        return table;
      }
    }, cancellation);
    if ('value' in observed) {
      return observed.value;
    }
    throw error;
  }
}
