import { withIcebergErrorCode, IcebergError } from '../../errors.js';
import type { CompletedPart } from '@aws-sdk/client-s3';
import type { StagedFileWriter } from '../files/file-io.js';
import type { S3Location } from './location.js';
import { loadS3Sdk } from './sdk.js';
import { UploadBuffer } from '../uploads/buffer.js';
import {
  createS3Upload,
  finishS3Upload,
  publishedUpload,
  s3Status,
  s3UploadHeaders,
} from './upload.js';
import type { PublishedUpload, S3Request, S3Upload } from './upload.js';
import type { S3MultipartOptions } from './types.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const maxParts = 10_000;

export function s3PartSize(
  option: boolean | S3MultipartOptions | undefined,
): number | undefined {
  if (option === false) {
    return;
  }
  const bytes =
    typeof option === 'object'
      ? (option.partSizeBytes ?? 16 * bytesPerMebibyte)
      : 16 * bytesPerMebibyte;
  if (
    !Number.isSafeInteger(bytes) || bytes < 5 * bytesPerMebibyte ||
    bytes > 5120 * bytesPerMebibyte
  ) {
    throw withIcebergErrorCode(
      new RangeError(
        'S3 multipart part size must be an integer from 5 MiB through 5 GiB',
      ),
      'INVALID_ARGUMENT',
    );
  }
  return bytes;
}

async function abortMultipart(
  { DeleteObjectCommand, AbortMultipartUploadCommand }: ReturnType<
    typeof loadS3Sdk
  >,
  object: S3Location,
  run: S3Request,
  published: () => PublishedUpload | undefined,
  uploadId: () => string | undefined,
): Promise<void> {
  // Cleanup uses fresh requests even when the write was cancelled.
  try {
    if (published()) {
      await run((client) =>
        client.send(new DeleteObjectCommand({ ...object, ...published() })),
      );
    } else if (uploadId()) {
      await run((client) =>
        client.send(
          new AbortMultipartUploadCommand({
            ...object, UploadId: uploadId(),
          }),
        ),
      );
    }
  } catch (error) {
    const status = s3Status(error);
    if (
      status !== 404 &&
      !(published() && (status === 409 || status === 412))
    ) {
      throw error;
    }
  }
}

function completeMultipart(
  { CompleteMultipartUploadCommand, PutObjectCommand }: ReturnType<
    typeof loadS3Sdk
  >,
  object: S3Location,
  request: S3Request,
  options: { abortSignal: AbortSignal } | undefined,
  uploadId: string | undefined,
  parts: CompletedPart[],
  tail: Uint8Array,
  ownership: S3Upload | undefined,
) {
  return uploadId
    ? request((client) =>
        client.send(
          new CompleteMultipartUploadCommand({
            ...object,
            UploadId: uploadId,
            MultipartUpload: { Parts: parts },
            IfNoneMatch: '*',
          }),
          options,
        ),
      )
    : request((client) =>
        client.send(
          new PutObjectCommand({
            ...object,
            ...s3UploadHeaders(ownership),
            Body: tail,
            ContentLength: tail.length,
            IfNoneMatch: '*',
          }),
          options,
        ),
      );
}

export function s3MultipartWriter(
  object: S3Location,
  partSize: number,
  run: S3Request,
  signal?: AbortSignal,
  recover = false,
): StagedFileWriter {
  const sdk = loadS3Sdk();
  const { CreateMultipartUploadCommand, UploadPartCommand } = sdk;
  const options = signal && { abortSignal: signal };
  const parts: CompletedPart[] = [];
  const ownership = createS3Upload(recover);
  let size = 0;
  let uploadId: string | undefined;
  const pending = new UploadBuffer(partSize);
  let closed = false;
  let published: PublishedUpload | undefined;
  let aborting: Promise<void> | undefined;

  const request: S3Request = async (send) => {
    signal?.throwIfAborted();
    try {
      return await run(send);
    } catch (error) {
      signal?.throwIfAborted();
      throw error;
    }
  };

  async function upload(bytes: Uint8Array): Promise<void> {
    signal?.throwIfAborted();
    const part = parts.length + 1;
    if (part > maxParts) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'S3 multipart upload exceeds 10,000 parts',
      );
    }
    if (!uploadId) {
      const opened = await request((client) =>
        client.send(
          new CreateMultipartUploadCommand({
            ...object, ...s3UploadHeaders(ownership),
          }),
          options,
        ),
      );
      if (!opened.UploadId) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'S3 did not return a multipart upload ID',
        );
      }
      uploadId = opened.UploadId;
      signal?.throwIfAborted();
    }
    const result = await request((client) =>
      client.send(
        new UploadPartCommand({
          ...object,
          UploadId: uploadId,
          PartNumber: part,
          Body: bytes,
          ContentLength: bytes.length,
        }),
        options,
      ),
    );
    if (!result.ETag) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'S3 did not return an ETag for an uploaded part',
      );
    }
    parts.push({ ETag: result.ETag, PartNumber: part });
  }

  async function abort(): Promise<void> {
    closed = true;
    pending.take();
    return abortMultipart(sdk, object, run, () => published, () => uploadId);
  }

  return {
    async append(bytes) {
      if (closed) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'S3 staged writer is closed',
        );
      }
      signal?.throwIfAborted();
      await pending.append(bytes, upload);
      size += bytes.byteLength;
    },
    async finish() {
      if (closed) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'S3 staged writer is closed',
        );
      }
      closed = true;
      signal?.throwIfAborted();
      const tail = pending.take();
      if (uploadId && tail.length) {
        await upload(tail);
      }
      signal?.throwIfAborted();
      const { ETag: etag, VersionId: versionId } = await finishS3Upload(
        sdk, object, size, ownership, request, signal,
        () => completeMultipart(
          sdk, object, request, options, uploadId, parts, tail, ownership,
        ),
      );
      published = publishedUpload(etag, versionId);
      uploadId = undefined;
      signal?.throwIfAborted();
    },
    abort: () => (aborting ??= abort()),
  };
}
