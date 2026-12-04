import { getIcebergErrorCode } from '../../errors.js';

export function isMissingFile(error: unknown): boolean {
  return getIcebergErrorCode(error) === 'FILE_NOT_FOUND' || (
    error !== null &&
    typeof error === 'object' &&
    'code' in error &&
    (error.code === 'ENOENT' || error.code === 'ENOTDIR')
  );
}
