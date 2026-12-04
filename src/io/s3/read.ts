import type {
  GetObjectCommandOutput,
  HeadObjectCommandOutput,
  S3Client,
} from '@aws-sdk/client-s3';
import { IcebergError } from '../../errors.js';
import { checkedRangeReader, contentRangeSize } from '../files/file-io.js';
import type { ObjectStoreReadOperations } from '../types.js';
import type { FileVersion } from '../files/file-version.js';
import type { loadS3Sdk } from './sdk.js';
import { s3Location } from './location.js';
import { isS3EntityTag } from './upload.js';

async function objectBytes(
  output: GetObjectCommandOutput,
): Promise<Uint8Array> {
  if (!output.Body) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'S3 response left out the object body',
    );
  }
  return output.Body.transformToByteArray();
}

export function s3ReadOperations(
  { GetObjectCommand, HeadObjectCommand }: ReturnType<typeof loadS3Sdk>,
  client: S3Client,
  readOptions: (signal?: AbortSignal) =>
    { abortSignal: AbortSignal } | undefined,
): ObjectStoreReadOperations {
  return {
    async read(location, signal) {
      return objectBytes(
        await client.send(
          new GetObjectCommand(s3Location(location)),
          readOptions(signal),
        ),
      );
    },
    readRange: checkedRangeReader(
      async (location, offset, length, expectedSize, signal) => {
        const object = s3Location(location);
        if (offset < 0n || !Number.isSafeInteger(length) || length < 0) {
          throw new IcebergError('INVALID_ARGUMENT', 'Invalid S3 file range');
        }
        if (length === 0) {
          return new Uint8Array();
        }
        const end = offset + BigInt(length) - 1n;
        const output = await client.send(
          new GetObjectCommand({ ...object, Range: `bytes=${offset}-${end}` }),
          readOptions(signal),
        );
        const total = contentRangeSize(output.ContentRange, offset, end);
        const invalid =
          output.$metadata.httpStatusCode !== 206 ||
          total === undefined ||
          (output.ContentLength !== undefined &&
            output.ContentLength !== length);
        if (invalid || (expectedSize !== undefined && total !== expectedSize)) {
          await output.Body?.transformToWebStream()
            .cancel()
            .catch(() => {});
          throw new IcebergError(
            invalid ? 'INVALID_RESPONSE' : 'CORRUPT_DATA',
            invalid
              ? 'S3 returned an unexpected byte range'
              : `Unexpected length for data file ${location}`,
          );
        }
        const bytes = await objectBytes(output);
        if (bytes.byteLength !== length) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'S3 returned an unexpected byte count',
          );
        }
        return bytes;
      },
    ),
    async size(location, signal) {
      const { ContentLength: length } = await client.send(
        new HeadObjectCommand(s3Location(location)),
        readOptions(signal),
      );
      if (length === undefined || !Number.isSafeInteger(length) || length < 0) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'S3 response has an invalid object length',
        );
      }
      return BigInt(length);
    },
    async getFileVersion(location, signal): Promise<FileVersion | undefined> {
      let output: HeadObjectCommandOutput;
      try {
        output = await client.send(
          new HeadObjectCommand(s3Location(location)),
          readOptions(signal),
        );
      } catch (error) {
        if (isMissingS3Object(error)) {
          return undefined;
        }
        throw error;
      }
      const version = output.ETag;
      const lastModifiedMs = output.LastModified?.getTime();
      if (
        !isS3EntityTag(version) ||
        typeof lastModifiedMs !== 'number' || !Number.isFinite(lastModifiedMs)
      ) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'S3 returned invalid object version metadata',
        );
      }
      return { version, lastModifiedMs };
    },
  };
}

function isMissingS3Object(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const name = 'name' in error ? error.name : undefined;
  const metadata = '$metadata' in error ? error.$metadata : undefined;
  const metadataStatus = typeof metadata === 'object' && metadata !== null &&
      'httpStatusCode' in metadata
    ? metadata.httpStatusCode
    : undefined;
  const response = '$response' in error ? error.$response : undefined;
  const responseStatus = typeof response === 'object' && response !== null &&
      'statusCode' in response
    ? response.statusCode
    : undefined;
  return metadataStatus === 404 || responseStatus === 404 ||
    name === 'NoSuchKey' || name === 'NotFound';
}
