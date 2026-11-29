import type { ObjectStoreFileIO } from '../types.js';
import type {
  RestStorageSignRequest,
  RestStorageSignResult,
} from '../../catalog/rest/signing.js';

export interface S3Credentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  expiration?: Date;
}

export interface S3MultipartOptions {
  /** Size of each full part. Defaults to 16 MiB. */
  partSizeBytes?: number;
}

export interface S3FileIOOptions {
  region?: string;
  endpoint?: string | URL;
  pathStyle?: boolean;
  crossRegion?: boolean;
  credentials?: S3Credentials | (() => S3Credentials | Promise<S3Credentials>);
  signal?: AbortSignal;
  /** Connection and socket inactivity timeout in ms. Defaults to 30,000. */
  timeoutMs?: number;
  signStorageRequest?: (
    request: RestStorageSignRequest,
  ) => Promise<RestStorageSignResult>;
  /**
   * Enables create-only multipart writes. Custom endpoints require explicit
   * opt-in.
   */
  multipart?: boolean | S3MultipartOptions;
  uploadRecovery?: boolean;
  deleteBatchSize?: number;
}

export interface S3FileIO extends ObjectStoreFileIO {
  deleteFiles(
    locations:
      | Iterable<string, unknown, unknown>
      | AsyncIterable<string, unknown, unknown>,
    signal?: AbortSignal,
  ): Promise<void>;
  /** Deletes keys beginning with the literal object prefix. */
  deletePrefix(prefix: string, signal?: AbortSignal): Promise<void>;
  destroy(): void;
}
