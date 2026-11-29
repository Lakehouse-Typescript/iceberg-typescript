import { IcebergError } from '../../errors.js';
import { array, object } from '../../metadata/index.js';
import { buffer } from 'node:stream/consumers';
import type { ObjectStoreListingOperations }
  from '../types.js';
import { gcsDirectory, gcsLocation, type GcsLocation } from './location.js';
import {
  discardGcsResponse, GcsFileIOError, type gcsRequest,
} from './request.js';

export function gcsListingOperations(
  send: ReturnType<typeof gcsRequest>,
  urlFor: (object: GcsLocation) => URL,
): ObjectStoreListingOperations {
  return {
    async *listFiles(directory, signal) {
      const { bucket, name: prefix } = gcsDirectory(directory);
      let token: string | undefined;
      do {
        const url = urlFor({ bucket, name: '' });
        url.searchParams.set('prefix', prefix);
        url.searchParams.set(
          'fields',
          'items(name,updated,generation,metageneration),nextPageToken',
        );
        if (token) {
          url.searchParams.set('pageToken', token);
        }
        const body = await buffer(await send('GET', url, { signal }));
        const page = object(
          JSON.parse(body.toString('utf8')),
          'GCS file listing',
        );
        for (const value of array(
          page.items ?? [],
          'GCS file listing entries',
        )) {
          const entry = object(value, 'GCS file listing entry');
          const { name, updated, generation, metageneration } = entry;
          const modified =
            typeof updated === 'string' ? Date.parse(updated) : NaN;
          if (
            typeof name !== 'string' ||
            !name.startsWith(prefix) ||
            !Number.isFinite(modified)
          ) {
            throw new IcebergError(
              'INVALID_RESPONSE',
              'GCS returned an invalid file listing',
            );
          }
          if (name.endsWith('/') || /[?#\r\n]/.test(name)) {
            continue;
          }
          const version =
            typeof generation === 'string' && typeof metageneration === 'string'
              ? generation + ':' + metageneration
              : undefined;
          yield {
            path: `gs://${bucket}/${name}`,
            lastModifiedMs: modified,
            ...(version && { version }),
          };
        }
        const next = page.nextPageToken;
        if (
          next !== undefined &&
          (typeof next !== 'string' || next === token)
        ) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'GCS returned an invalid listing page token',
          );
        }
        token = next;
      } while (token);
    },
    async deleteFileIfUnchanged(file, signal) {
      const version = /^([1-9]\d*):([1-9]\d*)$/.exec(file.version ?? '');
      const [, generation, metageneration] = version ?? [];
      if (!generation || !metageneration) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'GCS conditional deletion requires generation and metageneration',
        );
      }
      const url = urlFor(gcsLocation(file.path));
      url.searchParams.set('ifGenerationMatch', generation);
      url.searchParams.set('ifMetagenerationMatch', metageneration);
      try {
        const response = await send('DELETE', url, { signal });
        await discardGcsResponse(response);
        return response.statusCode !== 404;
      } catch (error) {
        if (error instanceof GcsFileIOError && error.status === 412) {
          return false;
        }
        throw error;
      }
    },
  };
}
