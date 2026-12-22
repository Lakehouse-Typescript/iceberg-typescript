import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import type { FileIO } from '../../../io/files/file-io.js';
import { catalogError, hasErrorCode } from '../../errors.js';

export async function readRegistrationMetadata(io: FileIO, location: string) {
  try {
    return await readTableMetadata(io, location);
  } catch (error) {
    if (
      hasErrorCode(error, 'EISDIR') ||
      (error instanceof Error && hasErrorCode(error.cause, 'EISDIR'))
    ) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Table metadata location must be a file',
        { cause: error },
      );
    }
    throw error;
  }
}
