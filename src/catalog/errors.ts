import {
  getIcebergErrorCode,
  hasErrorCode,
  IcebergError,
  missingDependency,
  withIcebergErrorCode,
} from '../errors.js';
import type { IcebergErrorCode } from '../errors.js';
import {
  CommitConflictError,
  LocalCommitUnknownError,
} from '../commit/errors.js';
import { stringifyIcebergJson } from '../metadata/json.js';
import {
  PostgreSQLTransactionUnknownError,
  SQLiteTransactionUnknownError,
  RestCatalogError,
  RestCommitUnknownError,
  RestInvalidJsonError,
  RestOAuth2Error,
  TablePurgeError,
  type RestErrorOperation,
} from '../error-definitions.js';
export {
  PostgreSQLTransactionUnknownError,
  SQLiteTransactionUnknownError,
  RestCatalogError,
  RestCommitUnknownError,
  RestInvalidJsonError,
  RestOAuth2Error,
  TablePurgeError,
  type RestErrorOperation,
} from '../error-definitions.js';

export {
  getIcebergErrorCode,
  hasErrorCode,
  IcebergError,
  CommitConflictError,
  LocalCommitUnknownError,
  missingDependency,
  withIcebergErrorCode,
};
export type { IcebergErrorCode };

export function catalogCommitConflictError(
  ...args: ConstructorParameters<typeof CommitConflictError>
): CommitConflictError {
  return new CommitConflictError(...args);
}

export function catalogLocalCommitUnknownError(
  ...args: ConstructorParameters<typeof LocalCommitUnknownError>
): LocalCommitUnknownError {
  return new LocalCommitUnknownError(...args);
}

export function postgresqlTransactionUnknownError(
  metadataLocations: readonly string[],
  cause: unknown,
): PostgreSQLTransactionUnknownError {
  return new PostgreSQLTransactionUnknownError(metadataLocations, cause);
}

export function sqliteTransactionUnknownError(
  metadataLocations: readonly string[],
  cause: unknown,
): SQLiteTransactionUnknownError {
  return new SQLiteTransactionUnknownError(metadataLocations, cause);
}


export function tablePurgeError(
  metadataLocation: string,
  pendingFiles: string[],
  errors: unknown[],
): TablePurgeError {
  return new TablePurgeError(metadataLocation, pendingFiles, errors);
}

export function catalogError<Code extends IcebergErrorCode>(
  icebergCode: Code,
  message: string,
  options?: ErrorOptions,
): IcebergError<Code> {
  return new IcebergError(icebergCode, message, options);
}

export function catalogTypeError(
  message: string,
  options?: ErrorOptions,
): TypeError {
  return new TypeError(message, options);
}

export function catalogAggregateError(
  errors: Iterable<unknown, unknown, unknown>,
  message?: string,
  options?: ErrorOptions,
): AggregateError {
  return new AggregateError(errors, message, options);
}

interface HttpFailure {
  status: number;
  type: string;
}

const errorResponses: Partial<Record<IcebergErrorCode, HttpFailure>> = {
  ACCESS_DENIED: { status: 403, type: 'ForbiddenException' },
  AUTHENTICATION_FAILED: { status: 401, type: 'NotAuthorizedException' },
  CATALOG_ALREADY_EXISTS: { status: 409, type: 'AlreadyExistsException' },
  FILE_NOT_FOUND: { status: 404, type: 'NotFoundException' },
  COMMIT_BASE_REPLACED: { status: 409, type: 'CommitFailedException' },
  COMMIT_CONFLICT: { status: 409, type: 'CommitFailedException' },
  DATA_SIZE_LIMIT: { status: 413, type: 'RequestEntityTooLargeException' },
  INVALID_ARGUMENT: { status: 400, type: 'BadRequestException' },
  INVALID_METADATA: { status: 400, type: 'BadRequestException' },
  INVALID_OPERATION: { status: 400, type: 'BadRequestException' },
  IDEMPOTENCY_KEY_REUSED: { status: 400, type: 'IdempotencyKeyReused' },
  NAMESPACE_NOT_EMPTY: { status: 409, type: 'NamespaceNotEmptyException' },
  SERVICE_UNAVAILABLE: { status: 503, type: 'ServiceUnavailableException' },
  SCAN_PLAN_NOT_FOUND: { status: 404, type: 'NoSuchPlanIdException' },
  THROTTLED: { status: 429, type: 'TooManyRequestsException' },
  TIMEOUT: { status: 504, type: 'GatewayTimeoutException' },
  UNSUPPORTED_FEATURE: { status: 406, type: 'UnsupportedOperationException' },
};

export function catalogErrorResponseDetails(
  error: unknown,
  action: string,
): Readonly<HttpFailure> {
  const code = getIcebergErrorCode(error);
  if (code === 'CATALOG_NOT_FOUND') {
    if (action === 'catalog.read') {
      return { status: 404, type: 'NotFoundException' };
    }
    if (action.includes('table')) {
      return { status: 404, type: 'NoSuchTableException' };
    }
    if (action.includes('view')) {
      return { status: 404, type: 'NoSuchViewException' };
    }
    if (action.includes('function')) {
      return { status: 404, type: 'NoSuchFunctionException' };
    }
    return { status: 404, type: 'NoSuchNamespaceException' };
  }
  return (code && errorResponses[code]) ?? {
    status: 500,
    type: 'InternalServerErrorException',
  };
}

function errorMessage(error: unknown): string {
  if (getIcebergErrorCode(error) !== undefined && error instanceof Error) {
    return error.message;
  }
  return 'Catalog request failed';
}

function jsonErrorResponse(
  message: string,
  type: string,
  status: number,
): Response {
  return new Response(stringifyIcebergJson({
    error: { message, type, code: status },
  }), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
    },
  });
}

export function errorResponse(error: unknown, action: string): Response {
  const failure = catalogErrorResponseDetails(error, action);
  return jsonErrorResponse(
    errorMessage(error),
    failure.type,
    failure.status,
  );
}

export function managementErrorResponse(
  error: unknown,
  action: string,
): Response {
  if (getIcebergErrorCode(error) === 'CATALOG_NOT_FOUND') {
    let type: string;
    if (action.startsWith('grant.')) {
      type = 'NoSuchCatalogException';
    } else if (action.startsWith('role.')) {
      type = 'NoSuchCatalogRoleException';
    } else if (action.startsWith('task.')) {
      type = error instanceof Error &&
          error.message === 'Catalog task not found'
        ? 'NoSuchCatalogTaskException'
        : 'NoSuchWarehouseException';
    } else if (action.startsWith('warehouse.')) {
      type = 'NoSuchWarehouseException';
    } else if (action.startsWith('deleted-tabular.')) {
      type = 'NoSuchWarehouseException';
    } else {
      type = 'NoSuchProjectException';
    }
    const message = error instanceof Error
      ? error.message
      : 'Resource not found';
    return jsonErrorResponse(message, type, 404);
  }
  return errorResponse(error, action);
}

export function restCatalogError(
  status: number,
  type: string,
  message: string,
  operation?: RestErrorOperation,
): RestCatalogError {
  return new RestCatalogError(status, type, message, operation);
}

export function isRestCommitConflict(
  error: unknown,
): error is RestCatalogError {
  return error instanceof RestCatalogError &&
    error.icebergCode === 'COMMIT_CONFLICT';
}

export function restCommitUnknownError(
  message: string,
  cause: unknown,
): RestCommitUnknownError {
  return new RestCommitUnknownError(message, cause);
}

export function restInvalidJsonError(cause: unknown): RestInvalidJsonError {
  return new RestInvalidJsonError(cause);
}

export function restOAuth2Error(
  status: number,
  code: string,
): RestOAuth2Error {
  return new RestOAuth2Error(status, code);
}
