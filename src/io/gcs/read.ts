import { IcebergError } from '../../errors.js';
import { checkedRangeReader } from '../files/file-io.js';
import { readCloudRange } from '../http/cloud-range.js';
import type { ObjectStoreReadOperations } from '../types.js';
import { gcsLocation, type GcsLocation } from './location.js';
import { buffer } from 'node:stream/consumers';
import { GcsFileIOError, type gcsRequest } from './request.js';
import { isRecord } from '../../metadata/index.js';
import type { FileVersion } from '../files/file-version.js';

export function gcsReadOperations(
  send: ReturnType<typeof gcsRequest>,
  urlFor: (object: GcsLocation) => URL,
): ObjectStoreReadOperations {
  const media = (location: string): URL => {
    const url = urlFor(gcsLocation(location));
    url.searchParams.set('alt', 'media');
    return url;
  };
  return {
    async read(location, signal) {
      const response = await send('GET', media(location), {
        signal,
        download: true,
        headers: { 'accept-encoding': 'gzip' },
      });
      if (response.statusCode !== 200) {
        response.destroy();
        throw new IcebergError(
          'INVALID_RESPONSE',
          'GCS returned an incomplete object',
        );
      }
      return buffer(response);
    },
    readRange: checkedRangeReader(
      async (location, offset, length, expectedSize, signal) => {
        const url = media(location);
        if (offset < 0n || !Number.isSafeInteger(length) || length < 0) {
          throw new IcebergError('INVALID_ARGUMENT', 'Invalid GCS file range');
        }
        if (length === 0) {
          return new Uint8Array();
        }
        const end = offset + BigInt(length) - 1n;
        const response = await send('GET', url, {
          signal,
          download: true,
          headers: {
            'accept-encoding': 'gzip',
            range: `bytes=${offset}-${end}`,
          },
        });
        return readCloudRange(
          response, 'GCS', location, offset, length, expectedSize,
        );
      },
    ),
    async size(location, signal) {
      const url = urlFor(gcsLocation(location));
      url.searchParams.set('fields', 'size');
      const response = await send('GET', url, {
        signal,
        headers: { accept: 'application/json', 'accept-encoding': 'identity' },
      });
      const metadata: unknown = JSON.parse(
        (await buffer(response)).toString('utf8'),
      );
      const size = isRecord(metadata) ? metadata.size : undefined;
      if (typeof size !== 'string' || !/^\d+$/.test(size)) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'GCS returned an invalid object size',
        );
      }
      return BigInt(size);
    },
    async getFileVersion(location, signal): Promise<FileVersion | undefined> {
      try {
        const url = urlFor(gcsLocation(location));
        url.searchParams.set('fields', 'generation,metageneration,updated');
        const response = await send('GET', url, {
          signal,
          headers: {
            accept: 'application/json',
            'accept-encoding': 'identity',
          },
        });
        const metadata: unknown = JSON.parse(
          (await buffer(response)).toString('utf8'),
        );
        const version = isRecord(metadata) &&
            typeof metadata.generation === 'string' &&
            typeof metadata.metageneration === 'string'
          ? `${metadata.generation}:${metadata.metageneration}`
          : undefined;
        const lastModifiedMs = isRecord(metadata) &&
            typeof metadata.updated === 'string'
          ? Date.parse(metadata.updated)
          : NaN;
        if (!version || !Number.isFinite(lastModifiedMs)) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'GCS returned invalid object version metadata',
          );
        }
        return { version, lastModifiedMs };
      } catch (error) {
        if (error instanceof GcsFileIOError && error.status === 404) {
          return undefined;
        }
        throw error;
      }
    },
  };
}
