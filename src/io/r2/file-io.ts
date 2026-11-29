import { IcebergError } from '../../errors.js';
import { createS3FileIO } from '../s3/file-io.js';
import { s3Endpoint } from '../s3/location.js';
import type { S3FileIO, S3FileIOOptions } from '../s3/types.js';

export type R2EndpointOptions =
  | { accountId: string; s3Endpoint?: never }
  | { accountId?: never; s3Endpoint: string | URL };

export type R2FileIOOptions = R2EndpointOptions & {
  credentials: NonNullable<S3FileIOOptions['credentials']>;
  signal?: AbortSignal;
};

export type R2FileIO = Omit<S3FileIO, 'deleteFileIfUnchanged'>;

export function r2Settings(options: R2EndpointOptions): {
  endpoint: URL;
  region: string;
  pathStyle: boolean;
} {
  let endpoint: URL;
  if (options.s3Endpoint !== undefined) {
    if (options.accountId !== undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Choose an R2 account ID or an S3 endpoint',
      );
    }
    endpoint = s3Endpoint(options.s3Endpoint);
  } else {
    if (
      typeof options.accountId !== 'string' ||
      !/^[a-f\d]{32}$/i.test(options.accountId)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'An R2 account ID or S3 endpoint is required',
      );
    }
    endpoint = new URL(
      'https://' + options.accountId + '.r2.cloudflarestorage.com',
    );
  }
  return { endpoint, region: 'auto', pathStyle: true };
}

export function createR2FileIO(options: R2FileIOOptions): R2FileIO {
  if (!options.credentials) {
    throw new IcebergError(
      'AUTHENTICATION_FAILED',
      'R2 storage credentials are required',
    );
  }
  const { deleteFileIfUnchanged: _conditionalDelete, ...io } = createS3FileIO({
    ...r2Settings(options),
    credentials: options.credentials,
    ...(options.signal && { signal: options.signal }),
  });
  return io;
}
