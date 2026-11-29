import { checkCommitStatus } from '../../commit/status.js';
import type { CommitStatusPolicy } from '../../commit/status.js';
import { IcebergError } from '../../errors.js';
import type { IcebergErrorCode } from '../../errors.js';

export type RestErrorOperation = 'catalog' | 'commit' | 'create' |
  'drop-namespace';

const missingCatalogTypes = new Set([
  'NoSuchNamespaceException',
  'NoSuchTableException',
  'NoSuchViewException',
  'NoSuchFunctionException',
  'NoSuchWarehouseException',
  'NoSuchPlanIdException',
  'NoSuchPlanTaskException',
]);

function restErrorCode(
  status: number,
  type: string,
  operation?: RestErrorOperation,
): IcebergErrorCode {
  switch (status) {
    case 400:
      return type === 'NamespaceNotEmptyException'
        ? 'NAMESPACE_NOT_EMPTY'
        : 'INVALID_ARGUMENT';
    case 401:
    case 419:
      return 'AUTHENTICATION_FAILED';
    case 403:
      return 'ACCESS_DENIED';
    case 404:
      if (operation || missingCatalogTypes.has(type)) {
        return 'CATALOG_NOT_FOUND';
      }
      break;
    case 405:
    case 406:
    case 501:
      return 'UNSUPPORTED_FEATURE';
    case 408:
    case 504:
      return 'TIMEOUT';
    case 409:
      if (operation === 'commit') {
        return 'COMMIT_CONFLICT';
      }
      if (operation === 'drop-namespace') {
        return 'NAMESPACE_NOT_EMPTY';
      }
      if (operation === 'create') {
        return 'CATALOG_ALREADY_EXISTS';
      }
      switch (type) {
        case 'AlreadyExistsException':
          return 'CATALOG_ALREADY_EXISTS';
        case 'CommitFailedException':
          return 'COMMIT_CONFLICT';
        case 'NamespaceNotEmptyException':
          return 'NAMESPACE_NOT_EMPTY';
      }
      break;
    case 422:
      return 'INVALID_ARGUMENT';
    case 429:
      return 'THROTTLED';
    case 503:
      return 'SERVICE_UNAVAILABLE';
  }
  return 'REST_FAILURE';
}

export class RestCatalogError extends IcebergError {
  constructor(
    readonly status: number,
    readonly type: string,
    message: string,
    operation?: RestErrorOperation,
  ) {
    super(restErrorCode(status, type, operation), message);
    this.name = 'RestCatalogError';
  }
}

export function isRestCommitConflict(
  error: unknown,
): error is RestCatalogError {
  return error instanceof RestCatalogError &&
    error.icebergCode === 'COMMIT_CONFLICT';
}

export class RestCommitUnknownError
  extends IcebergError<'COMMIT_STATE_UNKNOWN'>
{
  constructor(message: string, cause: unknown) {
    const detail =
      cause instanceof RestCatalogError
        ? ` (HTTP ${cause.status}${cause.type ? ` ${cause.type}` : ''}): ${cause
          .message}`
        : '';
    super('COMMIT_STATE_UNKNOWN', message + detail, { cause });
    this.name = 'RestCommitUnknownError';
  }
}

export class RestInvalidJsonError extends IcebergError<'INVALID_RESPONSE'> {
  constructor(cause: unknown) {
    super('INVALID_RESPONSE', 'REST catalog returned invalid JSON', { cause });
    this.name = 'Error';
  }
}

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
      throw new RestCommitUnknownError(message, error);
    }
    throw new RestCommitUnknownError(message, undefined);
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
      throw new RestCommitUnknownError(message, error);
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
