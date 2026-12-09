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

/** Error raised when a PostgreSQL transaction result cannot be confirmed. */
export class PostgreSQLTransactionUnknownError
  extends IcebergError<'COMMIT_STATE_UNKNOWN'>
{
  constructor(
    readonly metadataLocations: readonly string[],
    cause: unknown,
  ) {
    super('COMMIT_STATE_UNKNOWN', 'Could not confirm the PostgreSQL ' +
      'multi-table commit', { cause });
    this.name = 'PostgreSQLTransactionUnknownError';
  }
}

export function postgresqlTransactionUnknownError(
  metadataLocations: readonly string[],
  cause: unknown,
): PostgreSQLTransactionUnknownError {
  return new PostgreSQLTransactionUnknownError(metadataLocations, cause);
}

/** Error raised when a SQLite transaction result cannot be confirmed. */
export class SQLiteTransactionUnknownError
  extends IcebergError<'COMMIT_STATE_UNKNOWN'>
{
  constructor(
    readonly metadataLocations: readonly string[],
    cause: unknown,
  ) {
    super('COMMIT_STATE_UNKNOWN', 'Could not confirm the SQLite ' +
      'multi-table commit', { cause });
    this.name = 'SQLiteTransactionUnknownError';
  }
}

export function sqliteTransactionUnknownError(
  metadataLocations: readonly string[],
  cause: unknown,
): SQLiteTransactionUnknownError {
  return new SQLiteTransactionUnknownError(metadataLocations, cause);
}

/** Error describing a dropped table whose files remain to be purged. */
export class TablePurgeError extends AggregateError {
  readonly icebergCode = 'PURGE_INCOMPLETE';

  constructor(
    readonly metadataLocation: string,
    readonly pendingFiles: string[],
    errors: unknown[],
  ) {
    super(
      errors,
      'The catalog dropped the table but could not purge all of its files',
    );
    this.name = 'TablePurgeError';
  }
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

/** Error returned by an Iceberg REST catalog. */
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

/** Error raised when a REST commit result cannot be confirmed. */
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

export function restCommitUnknownError(
  message: string,
  cause: unknown,
): RestCommitUnknownError {
  return new RestCommitUnknownError(message, cause);
}

export class RestInvalidJsonError extends IcebergError<'INVALID_RESPONSE'> {
  constructor(cause: unknown) {
    super('INVALID_RESPONSE', 'REST catalog returned invalid JSON', { cause });
    this.name = 'Error';
  }
}

export function restInvalidJsonError(cause: unknown): RestInvalidJsonError {
  return new RestInvalidJsonError(cause);
}

/** Error returned by an OAuth2 token request to a REST catalog. */
export class RestOAuth2Error
  extends IcebergError<'AUTHENTICATION_FAILED' | 'TIMEOUT'>
{
  constructor(
    readonly status: number,
    readonly code: string,
  ) {
    super(
      code === 'timeout' ? 'TIMEOUT' : 'AUTHENTICATION_FAILED',
      `OAuth2 token request failed (${code})`,
    );
    this.name = 'RestOAuth2Error';
  }
}

export function restOAuth2Error(
  status: number,
  code: string,
): RestOAuth2Error {
  return new RestOAuth2Error(status, code);
}
