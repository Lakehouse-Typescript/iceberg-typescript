import type { S3Client } from '@aws-sdk/client-s3';
import { IcebergError, withIcebergErrorCode } from '../../errors.js';
import type { S3FileIO, S3FileIOOptions } from './types.js';
import { isS3EntityTag, s3Status } from './upload.js';
import type { loadS3Sdk } from './sdk.js';
import { s3Location, s3Prefix, type S3Location } from './location.js';
import type { s3ListingOperations } from './listing.js';
import { millisecondsPerSecond } from '../../units/time.js';
import { maxConcurrentSignedS3Deletes } from './constants.js';

async function deleteObjects(
  { DeleteObjectCommand, DeleteObjectsCommand }: ReturnType<typeof loadS3Sdk>,
  client: S3Client,
  objects: AsyncIterable<S3Location, unknown, unknown>,
  request: { abortSignal: AbortSignal } | undefined,
  signed: boolean,
  deleteBatchSize: number,
): Promise<void> {
  const batches = new Map<string, Set<string>>();
  const failures: unknown[] = [];
  const batchSize = signed
    ? Math.min(deleteBatchSize, maxConcurrentSignedS3Deletes)
    : deleteBatchSize;
  const flush = async (bucket: string, keys: Set<string>): Promise<void> => {
    request?.abortSignal.throwIfAborted();
    if (signed) {
      const results = await Promise.allSettled(
        [...keys].map((key) =>
          client.send(
            new DeleteObjectCommand({ Bucket: bucket, Key: key }),
            request,
          ),
        ),
      );
      for (const result of results) {
        if (result.status === 'rejected') {
          failures.push(result.reason);
        }
      }
    } else {
      try {
        const result = await client.send(
          new DeleteObjectsCommand({
            Bucket: bucket,
            Delete: {
              Objects: [...keys].map((key) => ({ Key: key })),
              Quiet: true,
            },
          }),
          request,
        );
        for (const incident of result.Errors ?? []) {
          const location =
            incident.Key === undefined
              ? bucket
              : `s3://${bucket}/${incident.Key}`;
          failures.push(
            new IcebergError(
              'IO_FAILURE',
              `S3 could not delete ${location}: ${incident.Code
                ?? 'UnknownError'}`,
            ),
          );
        }
      } catch (error) {
        request?.abortSignal.throwIfAborted();
        failures.push(
          new IcebergError(
            'IO_FAILURE',
            `S3 bulk delete failed in bucket ${bucket}`,
            { cause: error },
          ),
        );
      }
    }
  };
  for await (const { Bucket: bucket, Key: key } of objects) {
    request?.abortSignal.throwIfAborted();
    let keys = batches.get(bucket);
    if (!keys) {
      batches.set(bucket, (keys = new Set()));
    }
    keys.add(key);
    if (keys.size === batchSize) {
      batches.delete(bucket);
      await flush(bucket, keys);
    }
  }
  for (const [bucket, keys] of batches) {
    await flush(bucket, keys);
  }
  request?.abortSignal.throwIfAborted();
  if (failures.length) {
    throw withIcebergErrorCode(
      new AggregateError(failures, 'One or more S3 deletions failed'),
      'FILE_DELETE_INCOMPLETE',
    );
  }
}

export function s3DeleteOperations(
  sdk: ReturnType<typeof loadS3Sdk>,
  client: S3Client,
  options: S3FileIOOptions,
  deleteBatchSize: number,
  readOptions: (signal?: AbortSignal) =>
    { abortSignal: AbortSignal } | undefined,
  { listObjects, matchesListedObject }: ReturnType<typeof s3ListingOperations>,
): Pick<S3FileIO,
  'delete' | 'deleteFiles' | 'deletePrefix' | 'deleteFileIfUnchanged'
> {
  const { DeleteObjectCommand, HeadObjectCommand } = sdk;
  const sendOptions = options.signal && { abortSignal: options.signal };
  const remove = (
    objects: AsyncIterable<S3Location, unknown, unknown>,
    signal?: AbortSignal,
  ) =>
    deleteObjects(
      sdk, client, objects, readOptions(signal),
      options.signStorageRequest !== undefined, deleteBatchSize,
    );
  return {
    async delete(location) {
      await client.send(
        new DeleteObjectCommand(s3Location(location)),
        sendOptions,
      );
    },
    deleteFiles(locations, signal) {
      const objects = async function* () {
        for await (const location of locations) {
          yield s3Location(location);
        }
      };
      return remove(objects(), signal);
    },
    deletePrefix(prefix, signal) {
      const location = s3Prefix(prefix, 'delete prefix');
      const objects = async function* () {
        for await (const { Key: key } of listObjects(location, signal)) {
          yield { Bucket: location.Bucket, Key: key };
        }
      };
      return remove(objects(), signal);
    },
    async deleteFileIfUnchanged(file, signal) {
      if (!isS3EntityTag(file.version)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'S3 conditional deletion requires a quoted ETag',
        );
      }
      const location = s3Location(file.path);
      const object = { ...location, IfMatch: file.version };
      try {
        const current = await client.send(
          new HeadObjectCommand(object),
          readOptions(signal),
        );
        const modified = current.LastModified?.getTime();
        if (modified === undefined) {
          return false;
        }
        if (modified !== file.lastModifiedMs) {
          // HEAD rounds Last-Modified to seconds. Re-list the key to verify the
          // original precision.
          if (
            modified !== Math.floor(
              file.lastModifiedMs / millisecondsPerSecond,
            ) * millisecondsPerSecond ||
            !(await matchesListedObject(location, file, signal))
          ) {
            return false;
          }
        }
        await client.send(new DeleteObjectCommand(object), readOptions(signal));
        return true;
      } catch (error) {
        const status = s3Status(error);
        if (status === 404 || status === 412 || status === 409) {
          return false;
        }
        throw error;
      }
    },
  };
}
