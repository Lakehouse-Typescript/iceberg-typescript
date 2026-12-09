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
