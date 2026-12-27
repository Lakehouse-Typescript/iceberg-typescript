import type { CompactionState } from './commit/errors.js';
import type { OrphanFileCleanupResult } from './maintenance/files/orphans.js';

const codes = {
  ACCESS_DENIED: true,
  AUTHENTICATION_FAILED: true,
  CATALOG_ALREADY_EXISTS: true,
  CATALOG_NOT_FOUND: true,
  COMMIT_BASE_REPLACED: true,
  COMMIT_CONFLICT: true,
  COMMIT_STATE_UNKNOWN: true,
  CORRUPT_DATA: true,
  DATA_SIZE_LIMIT: true,
  ENCRYPTION_FAILED: true,
  FILE_ALREADY_EXISTS: true,
  FILE_DELETE_INCOMPLETE: true,
  FILE_NOT_FOUND: true,
  FILE_PRECONDITION_FAILED: true,
  FILE_WRITE_STATE_UNKNOWN: true,
  INTERNAL_ERROR: true,
  IDEMPOTENCY_KEY_REUSED: true,
  INVALID_ARGUMENT: true,
  INVALID_METADATA: true,
  INVALID_OPERATION: true,
  INVALID_RESPONSE: true,
  IO_FAILURE: true,
  NAMESPACE_NOT_EMPTY: true,
  ORPHAN_CLEANUP_INCOMPLETE: true,
  PARTIAL_COMPACTION: true,
  PURGE_INCOMPLETE: true,
  SCHEMA_MISMATCH: true,
  REST_FAILURE: true,
  SERVICE_UNAVAILABLE: true,
  SNAPSHOT_CLEANUP_INCOMPLETE: true,
  SCAN_PLAN_NOT_FOUND: true,
  THROTTLED: true,
  TIMEOUT: true,
  UNSUPPORTED_FEATURE: true,
};

export type IcebergErrorCode = keyof typeof codes;

function isKnownErrorCode(value: unknown): value is IcebergErrorCode {
  return typeof value === 'string' && Object.hasOwn(codes, value);
}

/** Error carrying a typed Iceberg error code. */
export class IcebergError<
  Code extends IcebergErrorCode = IcebergErrorCode,
> extends Error {
  constructor(
    readonly icebergCode: Code,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'IcebergError';
  }
}

export function invalidMetadata(message: string): never {
  throw new IcebergError('INVALID_METADATA', message);
}

/** Reads the code on the outer error, including errors from another bundle. */
export function getIcebergErrorCode(
  error: unknown,
): IcebergErrorCode | undefined {
  if (typeof error !== 'object' || error === null) {
    return;
  }
  try {
    const code: unknown = Object.getOwnPropertyDescriptor(error, 'icebergCode')
      ?.value;
    if (isKnownErrorCode(code)) {
      return code;
    }
  } catch {
    // An arbitrary thrown value can be a proxy with a throwing trap.
  }
}

/** Attaches a code when an error must retain its built-in prototype. */
export function withIcebergErrorCode<
  E extends Error,
  C extends IcebergErrorCode,
>(
  error: E,
  icebergCode: C,
): E & { readonly icebergCode: C } {
  return Object.assign(error, { icebergCode });
}

export function hasErrorCode(error: unknown, code: string): boolean {
  return error instanceof Error && 'code' in error && error.code === code;
}

export function missingDependency(
  error: unknown,
  dependency: string,
): unknown {
  if (error instanceof Error &&
      (hasErrorCode(error, 'ERR_MODULE_NOT_FOUND') ||
        hasErrorCode(error, 'MODULE_NOT_FOUND'))) {
    const missingPattern =
      /(?:Cannot|Could not) find (?:module|package) ['"]([^'"]+)['"]/u;
    const missing = missingPattern.exec(error.message)?.[1];
    if (missing !== dependency && !missing?.startsWith(dependency + '/')) {
      return error;
    }
    return new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Install ${dependency} to use this feature (npm install ${dependency})`,
      { cause: error },
    );
  }
  return error;
}

export class InvalidWkb extends Error {}

/** Error describing snapshot expiration with files pending cleanup. */
export class LocalSnapshotCleanupError extends AggregateError {
  readonly icebergCode = 'SNAPSHOT_CLEANUP_INCOMPLETE';

  constructor(
    readonly metadataLocation: string,
    readonly pendingFiles: string[],
    errors: unknown[],
  ) {
    super(
      errors,
      `Snapshot expiration committed at ${
        metadataLocation
      }, but file cleanup did not finish`,
    );
    this.name = 'LocalSnapshotCleanupError';
  }
}

export class OidcJwksAmbiguous extends Error {
  constructor() {
    super('OIDC signing key is ambiguous');
    this.name = 'OidcJwksAmbiguous';
  }
}

export class OidcJwksUnavailable extends Error {
  constructor() {
    super('OIDC signing keys are unavailable');
    this.name = 'OidcJwksUnavailable';
  }
}

export class OrcStripeTimezoneError extends Error {
  readonly icebergCode = 'INVALID_ARGUMENT';

  constructor() {
    super(
      'No fixed ORC writer timezone can represent all local timestamps ' +
        'in this stripe',
    );
  }
}

export class ParquetDataSizeLimitError extends Error {
  readonly icebergCode = 'DATA_SIZE_LIMIT';

  constructor(
    readonly rows: number,
    readonly bytes: number,
    readonly rowsBeforeGroup: number,
    readonly bytesBeforeGroup: number,
  ) {
    super('Parquet data pages exceed the file size target');
  }
}

export class ParquetEncryptionSizeError extends Error {
  readonly icebergCode = 'DATA_SIZE_LIMIT';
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

export class UnsupportedIcebergWireExpression extends Error {
  readonly icebergCode = 'UNSUPPORTED_FEATURE';
}

/** Error raised when orphan cleanup leaves candidates unprocessed. */
export class OrphanFileCleanupError
  extends IcebergError<'ORPHAN_CLEANUP_INCOMPLETE'>
{
  constructor(
    readonly result: OrphanFileCleanupResult,
    cause: unknown,
  ) {
    super(
      'ORPHAN_CLEANUP_INCOMPLETE',
      'Orphan file cleanup stopped before processing all candidates',
      { cause },
    );
    this.name = 'OrphanFileCleanupError';
  }
}

/** Error describing a compaction that committed some batches. */
export class PartialCompactionError<
  Table extends CompactionState = CompactionState,
> extends IcebergError<'PARTIAL_COMPACTION'> {
  constructor(
    readonly table: Table,
    readonly snapshotId: bigint | null,
    readonly committedBatches: number,
    cause: unknown,
  ) {
    super(
      'PARTIAL_COMPACTION',
      `Compaction stopped after ${committedBatches} committed ${
        committedBatches === 1 ? 'batch' : 'batches'}`,
      { cause },
    );
    this.name = 'PartialCompactionError';
  }
}

/** Error raised when local metadata publication cannot be confirmed. */
export class LocalCommitUnknownError
  extends IcebergError<'COMMIT_STATE_UNKNOWN'>
{
  constructor(
    readonly metadataLocation: string,
    cause: unknown,
  ) {
    super(
      'COMMIT_STATE_UNKNOWN',
      `Could not confirm local metadata publication at ${metadataLocation}`,
      { cause },
    );
    this.name = 'LocalCommitUnknownError';
  }
}

/** Error raised when a commit cannot apply to the current table state. */
export class CommitConflictError extends IcebergError<CommitConflictCode> {
  constructor(
    message = 'Table metadata changed during the commit',
    code: CommitConflictCode = 'COMMIT_CONFLICT',
  ) {
    super(code, message);
    this.name = 'CommitConflictError';
  }
}

export class MetadataReplacementError extends CommitConflictError {
  override readonly icebergCode = 'COMMIT_BASE_REPLACED';

  constructor() {
    super('Base metadata file was replaced during the commit');
  }
}


type CommitConflictCode =
  | 'COMMIT_CONFLICT'
  | 'COMMIT_BASE_REPLACED'
  | 'CATALOG_ALREADY_EXISTS'
  | 'CATALOG_NOT_FOUND'
  | 'UNSUPPORTED_FEATURE';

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

export class RestInvalidJsonError extends IcebergError<'INVALID_RESPONSE'> {
  constructor(cause: unknown) {
    super('INVALID_RESPONSE', 'REST catalog returned invalid JSON', { cause });
    this.name = 'Error';
  }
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
      switch (type) {
        case 'AlreadyExistsException':
          return 'CATALOG_ALREADY_EXISTS';
        case 'CommitFailedException':
          return 'COMMIT_CONFLICT';
        case 'NamespaceNotEmptyException':
          return 'NAMESPACE_NOT_EMPTY';
      }
      if (operation === 'create') {
        return 'CATALOG_ALREADY_EXISTS';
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

const missingCatalogTypes = new Set([
  'NoSuchNamespaceException',
  'NoSuchTableException',
  'NoSuchViewException',
  'NoSuchFunctionException',
  'NoSuchWarehouseException',
  'NoSuchPlanIdException',
  'NoSuchPlanTaskException',
]);

export type RestErrorOperation = 'catalog' | 'commit' | 'create' |
  'drop-namespace';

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

export class UnverifiedTableLocationsError
  extends IcebergError<'INVALID_OPERATION'>
{
  constructor() {
    super('INVALID_OPERATION', 'Could not verify existing table locations');
    this.name = 'UnverifiedTableLocationsError';
  }
}

export class OrcWriteLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor(message: string, options?: ErrorOptions) {
    super('DATA_SIZE_LIMIT', message, options);
  }
}

export class OrcFileTailLimitError extends OrcWriteLimitError {}


export class ParquetPageLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor(
    resource: string,
    actual: number,
    limit: number,
    column: string,
  ) {
    super(
      'DATA_SIZE_LIMIT',
      `Parquet page limit exceeded for ${resource} in column ${column} ` +
        `(${actual}, limit ${limit})`,
    );
  }
}

export class ParquetReadAheadCapacityError
  extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor() {
    super('DATA_SIZE_LIMIT', 'Parquet read-ahead buffer allowance exhausted');
  }
}

/** HTTP error returned by Azure Blob Storage. */
export class AzureFileIOError extends IcebergError {
  constructor(
    readonly status: number,
    readonly code: string | undefined,
    method: string,
  ) {
    super(
      code === 'BlobAlreadyExists'
        ? 'FILE_ALREADY_EXISTS'
        : storageHttpErrorCode(status),
      'Azure Blob ' + method + ' returned HTTP ' + status,
    );
    this.name = 'AzureFileIOError';
  }
}

/** HTTP error returned by Google Cloud Storage. */
export class GcsFileIOError extends IcebergError {
  constructor(
    readonly status: number,
    method: string,
  ) {
    super(
      storageHttpErrorCode(status),
      `GCS ${method} returned HTTP ${status}`,
    );
    this.name = 'GcsFileIOError';
  }
}

export function storageHttpErrorCode(status: number): IcebergErrorCode {
  switch (status) {
    case 401:
      return 'AUTHENTICATION_FAILED';
    case 403:
      return 'ACCESS_DENIED';
    case 404:
      return 'FILE_NOT_FOUND';
    case 408:
    case 504:
      return 'TIMEOUT';
    case 409:
    case 412:
      return 'FILE_PRECONDITION_FAILED';
    case 429:
      return 'THROTTLED';
    case 503:
      return 'SERVICE_UNAVAILABLE';
    default:
      return 'IO_FAILURE';
  }
}

export class TruncatedAvroRecord extends IcebergError<'CORRUPT_DATA'> {
  constructor() {
    super('CORRUPT_DATA', 'Truncated Avro record');
  }
}

/** Match IcebergError and optionally narrow its icebergCode. */
export function isIcebergError<
  Value extends IcebergError['icebergCode'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is IcebergError & { readonly icebergCode: Value };
export function isIcebergError(
  error: unknown, ...codes: IcebergError['icebergCode'][]
): error is IcebergError;
export function isIcebergError(
  error: unknown, ...codes: IcebergError['icebergCode'][]
): error is IcebergError {
  if (!(error instanceof IcebergError)) {
    return false;
  }
  const failure: IcebergError = error;
  return codes.length === 0 || codes.includes(failure.icebergCode);
}
