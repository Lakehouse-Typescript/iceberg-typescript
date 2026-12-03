import type { S3Client } from '@aws-sdk/client-s3';
import { IcebergError } from '../../errors.js';
import type { ListedFile } from '../files/file-io.js';
import type { S3FileIO } from './types.js';
import type { loadS3Sdk } from './sdk.js';
import { s3Directory, type S3Location } from './location.js';

export function s3ListingOperations(
  { ListObjectsV2Command }: ReturnType<typeof loadS3Sdk>,
  client: S3Client,
  readOptions: (signal?: AbortSignal) =>
    { abortSignal: AbortSignal } | undefined,
) {
  async function* listObjects(
    { Bucket: bucket, Key: prefix }: S3Location,
    signal?: AbortSignal,
  ) {
    let token: string | undefined;
    do {
      const page = await client.send(
        new ListObjectsV2Command({
          Bucket: bucket, Prefix: prefix, ContinuationToken: token,
        }),
        readOptions(signal),
      );
      for (const item of page.Contents ?? []) {
        if (!item.Key || !item.Key.startsWith(prefix)) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'S3 returned an invalid file listing',
          );
        }
        yield { ...item, Key: item.Key };
      }
      if (
        page.IsTruncated &&
        (!page.NextContinuationToken || page.NextContinuationToken === token)
      ) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'S3 returned an invalid listing continuation token',
        );
      }
      token = page.IsTruncated ? page.NextContinuationToken : undefined;
    } while (token);
  }
  async function matchesListedObject(
    location: S3Location,
    file: ListedFile,
    signal?: AbortSignal,
  ): Promise<boolean> {
    try {
      for await (const item of listObjects(location, signal)) {
        if (item.Key === location.Key) {
          return (
            item.ETag === file.version &&
            item.LastModified?.getTime() === file.lastModifiedMs
          );
        }
      }
    } catch (error) {
      if (!(error instanceof Error) || error.name !== 'AccessDenied') {
        throw error;
      }
    }
    return false;
  }
  const listing: Pick<S3FileIO, 'listFiles'> = {
    async *listFiles(directory, signal) {
      const location = s3Directory(directory);
      for await (const {
        Key: key, LastModified: lastModified, ETag: etag,
      } of listObjects(location, signal)) {
        const modified = lastModified?.getTime();
        if (modified === undefined || !Number.isFinite(modified)) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'S3 returned an invalid file listing',
          );
        }
        if (key.endsWith('/') || /[?#]/.test(key)) {
          continue;
        }
        yield {
          path: `s3://${location.Bucket}/${key}`,
          lastModifiedMs: modified,
          ...(etag && { version: etag }),
        };
      }
    },
  };
  return { listObjects, matchesListedObject, ...listing };
}
