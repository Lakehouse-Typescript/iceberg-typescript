import type { IncomingMessage } from 'node:http';
import { buffer } from 'node:stream/consumers';
import { IcebergError } from '../../errors.js';
import { contentRangeSize } from '../files/file-io.js';

export async function readCloudRange(
  response: IncomingMessage,
  service: string,
  location: string,
  offset: bigint,
  length: number,
  expectedSize: bigint | undefined,
): Promise<Buffer> {
  const total = contentRangeSize(
    response.headers['content-range'], offset, offset + BigInt(length) - 1n,
  );
  const declared = response.headers['content-length'];
  const invalid =
    response.statusCode !== 206 ||
    total === undefined ||
    (declared !== undefined && declared !== String(length));
  if (invalid || (expectedSize !== undefined && total !== expectedSize)) {
    response.destroy();
    throw new IcebergError(
      invalid ? 'INVALID_RESPONSE' : 'CORRUPT_DATA',
      invalid
        ? `${service} returned an unexpected byte range`
        : `Unexpected length for data file ${location}`,
    );
  }
  const bytes = await buffer(response);
  if (bytes.byteLength !== length) {
    throw new IcebergError(
      'INVALID_RESPONSE', `${service} returned an unexpected byte count`,
    );
  }
  return bytes;
}
