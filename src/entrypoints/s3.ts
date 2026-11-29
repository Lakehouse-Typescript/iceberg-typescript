/** @module iceberg-typescript/s3 */

import { createS3FileIO as createFileIO } from '../io/s3/file-io.js';
import type { S3FileIO, S3FileIOOptions } from '../io/s3/types.js';

export function createS3FileIO(options?: S3FileIOOptions): S3FileIO {
  return createFileIO(options);
}
export type {
  S3Credentials,
  S3FileIO,
  S3FileIOOptions,
  S3MultipartOptions,
} from '../io/s3/types.js';
