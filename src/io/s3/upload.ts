import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { S3Client, HeadObjectOutput } from '@aws-sdk/client-s3';
import { IcebergError } from '../../errors.js';
import { combineReadSignals } from '../files/file-io.js';
import { isRecord } from '../../metadata/schema/values.js';
import type { S3Location } from './location.js';
import type { loadS3Sdk } from './sdk.js';
import { isRetryableUploadError } from '../uploads/retry.js';

const uploadIdKey = 'iceberg-upload-id';

export type S3Request = <T>(
  request: (client: S3Client) => Promise<T>,
) => Promise<T>;

export interface S3Upload {
  readonly id: string;
}

export function createS3Upload(enabled: boolean): S3Upload | undefined {
  return enabled ? { id: randomUUID() } : undefined;
}

export function s3UploadHeaders(upload: S3Upload | undefined) {
  return upload && { Metadata: { [uploadIdKey]: upload.id } };
}

export function s3Status(error: unknown): number | undefined {
  const metadata = isRecord(error) && error.$metadata;
  const status = isRecord(metadata) && metadata.httpStatusCode;
  return typeof status === 'number' ? status : undefined;
}

export function isS3EntityTag(value: unknown): value is string {
  return typeof value === 'string' && /^"[^"\r\n]+"$/.test(value);
}

export type PublishedUpload = { IfMatch: string; VersionId?: string };

export function publishedUpload(
  etag: string | undefined,
  versionId: string | undefined,
): PublishedUpload {
  if (!isS3EntityTag(etag)) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'S3 returned an invalid ETag for the completed file',
    );
  }
  return {
    IfMatch: etag,
    ...(versionId && versionId !== 'null' && { VersionId: versionId }),
  };
}

function retryableS3Error(error: unknown): boolean {
  if (isRetryableUploadError(error, s3Status(error))) {
    return true;
  }
  return (
    isRecord(error) &&
    (error.name === 'TimeoutError' ||
      error.name === 'NetworkingError' ||
      error.name === 'RequestTimeout')
  );
}

function canConfirm(error: unknown): boolean {
  const status = s3Status(error);
  return (
    status === 409 ||
    status === 412 ||
    (isRecord(error) && error.name === 'NoSuchUpload') ||
    retryableS3Error(error)
  );
}

async function readCompletion(
  { HeadObjectCommand }: ReturnType<typeof loadS3Sdk>,
  object: S3Location,
  request: S3Request,
  signal: AbortSignal,
): Promise<HeadObjectOutput | undefined> {
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const result = await request((client) => client.send(
        new HeadObjectCommand(object),
        { abortSignal: signal },
      ));
      signal.throwIfAborted();
      return result;
    } catch (error) {
      if (
        signal.aborted ||
        (s3Status(error) !== 404 && !retryableS3Error(error))
      ) {
        return;
      }
    }
    if (attempt < 2) {
      await delay(50 * 2 ** attempt * (0.5 + Math.random() / 2), undefined, {
        signal,
      }).catch(() => undefined);
      if (signal.aborted) {
        return;
      }
    }
  }
}

type WriteResult = {
  ETag?: string | undefined;
  VersionId?: string | undefined;
};

export async function finishS3Upload(
  sdk: ReturnType<typeof loadS3Sdk>,
  object: S3Location,
  size: number,
  upload: S3Upload | undefined,
  request: S3Request,
  signal: AbortSignal | undefined,
  write: () => Promise<WriteResult>,
): Promise<WriteResult> {
  try {
    return await write();
  } catch (error) {
    signal?.throwIfAborted();
    if (!upload || !canConfirm(error)) {
      throw error;
    }
    const timeout = AbortSignal.timeout(5000);
    const probe = combineReadSignals(signal, timeout) ?? timeout;
    const result = await readCompletion(sdk, object, request, probe);
    signal?.throwIfAborted();
    const id = result?.Metadata?.[uploadIdKey];
    if (id === upload.id &&
      result?.ContentLength === size && isS3EntityTag(result.ETag)) {
      return result;
    }
    if (result && id !== upload.id) {
      throw new IcebergError(
        'FILE_ALREADY_EXISTS',
        'S3 key contains a different upload',
        { cause: error },
      );
    }
    throw new IcebergError(
      'FILE_WRITE_STATE_UNKNOWN',
      'S3 upload could not be confirmed',
      { cause: error },
    );
  }
}
