import type { GetObjectCommandOutput, S3Client } from '@aws-sdk/client-s3';
import { IcebergError } from '../../errors.js';
import { checkedRangeReader, contentRangeSize } from '../files/file-io.js';
import type { ObjectStoreReadOperations } from '../types.js';
import type { loadS3Sdk } from './sdk.js';
import { s3Location } from './location.js';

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
  };
}
