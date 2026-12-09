import { IcebergError } from '../../errors.js';
import { storageHttpErrorCode } from '../files/file-io.js';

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
