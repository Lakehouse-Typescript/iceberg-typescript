import { getIcebergErrorCode, IcebergError } from '../../errors.js';

function nativeErrorCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null) {return;}
  try {
    const code: unknown = Object.getOwnPropertyDescriptor(error, 'code')?.value;
    return typeof code === 'string' ? code : undefined;
  } catch {
    return;
  }
}

export function isMissingFile(error: unknown): boolean {
  return getIcebergErrorCode(error) === 'FILE_NOT_FOUND' || (
    error !== null &&
    typeof error === 'object' &&
    'code' in error &&
    (error.code === 'ENOENT' || error.code === 'ENOTDIR')
  );
}

/** Adds a stable Iceberg code to native local filesystem failures. */
export function normalizeFileError(error: unknown): unknown {
  if (getIcebergErrorCode(error)) {return error;}
  if (error instanceof Error && error.name === 'AbortError') {return error;}

  const code = nativeErrorCode(error);
  if (code === 'ABORT_ERR') {return error;}
  if (code === 'ENOENT' || code === 'ENOTDIR') {
    return Object.assign(new IcebergError(
      'FILE_NOT_FOUND', 'Local storage file was not found', { cause: error },
    ), { code });
  }
  if (code && /^E[A-Z0-9_]+$/.test(code)) {
    return Object.assign(new IcebergError(
      'IO_FAILURE', 'Local storage operation failed', { cause: error },
    ), { code });
  }
  return error;
}
