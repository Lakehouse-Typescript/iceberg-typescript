import { buffer } from 'node:stream/consumers';
import type { ObjectStoreReadOperations } from '../types.js';
import type { FileVersion } from '../files/file-version.js';
import { azureLocation } from './location.js';
import { IcebergError } from '../../errors.js';
import { AzureFileIOError } from './request-error.js';
import { checkedRangeReader } from '../files/file-io.js';
import { readCloudRange } from '../http/cloud-range.js';
import type { azureSender } from './request.js';

export function azureReadOperations(
  send: ReturnType<typeof azureSender>,
): ObjectStoreReadOperations {
  return {
    async read(location, signal) {
      return buffer(await send('GET', location, 200, {
        signal, download: true,
      }));
    },
    readRange: checkedRangeReader(
      async (location, offset, length, expectedSize, signal) => {
        if (offset < 0n || !Number.isSafeInteger(length) || length < 0) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Invalid Azure file range',
          );
        }
        if (length === 0) {
          azureLocation(location);
          return new Uint8Array();
        }
        const end = offset + BigInt(length) - 1n;
        const response = await send('GET', location, 206, {
          signal,
          download: true,
          headers: { range: 'bytes=' + offset + '-' + end },
        });
        return readCloudRange(
          response, 'Azure Blob', location, offset, length, expectedSize,
        );
      },
    ),
    async size(location, signal) {
      const response = await send('HEAD', location, 200, { signal });
      response.resume();
      const value = response.headers['content-length'];
      if (typeof value !== 'string' || !/^\d+$/.test(value)) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'Azure Blob returned an invalid size',
        );
      }
      return BigInt(value);
    },
    async getFileVersion(location, signal): Promise<FileVersion | undefined> {
      try {
        const response = await send('HEAD', location, 200, { signal });
        const version = response.headers.etag;
        const modified = response.headers['last-modified'];
        response.resume();
        const lastModifiedMs = typeof modified === 'string'
          ? Date.parse(modified)
          : NaN;
        if (!version || !Number.isFinite(lastModifiedMs)) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'Azure returned invalid object version metadata',
          );
        }
        return { version, lastModifiedMs };
      } catch (error) {
        if (error instanceof AzureFileIOError && error.status === 404) {
          return undefined;
        }
        throw error;
      }
    },
  };
}
