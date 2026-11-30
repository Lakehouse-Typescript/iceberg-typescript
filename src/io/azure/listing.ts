import { buffer } from 'node:stream/consumers';
import { azureBlobEtag } from './block-upload.js';
import { parseAzureFileList } from './list-files.js';
import type { ObjectStoreListingOperations }
  from '../types.js';
import { azureDirectory } from './location.js';
import { AzureFileIOError } from './request-error.js';
import { IcebergError } from '../../errors.js';
import type { azureSender } from './request.js';

const azureListPageSize = 1000;

export function azureListingOperations(
  send: ReturnType<typeof azureSender>,
): ObjectStoreListingOperations {
  return {
    async *listFiles(directory, signal) {
      const { container, host, name: prefix } = azureDirectory(directory);
      const scheme = directory.slice(0, directory.indexOf(':'));
      let marker = '';
      do {
        const query = new URLSearchParams({
          restype: 'container',
          comp: 'list',
          prefix,
          maxresults: String(azureListPageSize),
        });
        if (marker) {
          query.set('marker', marker);
        }
        const response = await send('GET', directory, 200, {
          signal,
          query,
          listing: true,
          headers: { accept: 'application/xml' },
        });
        const page = parseAzureFileList(
          (await buffer(response)).toString('utf8'),
        );
        for (const blob of page.blobs) {
          const modified = Date.parse(blob.modified);
          if (
            !blob.name ||
            !blob.name.startsWith(prefix) ||
            !Number.isFinite(modified)
          ) {
            throw new IcebergError(
              'INVALID_RESPONSE',
              'Azure returned an invalid file listing entry',
            );
          }
          if (
            blob.resourceType === 'directory' ||
            blob.name.endsWith('/') ||
            /[\r\n]/.test(blob.name)
          ) {
            continue;
          }
          yield {
            path: `${scheme}://${container}@${host}/${blob.name}`,
            lastModifiedMs: modified,
            ...(blob.etag && { version: blob.etag }),
          };
        }
        if (page.marker && page.marker === marker) {
          throw new IcebergError(
            'INVALID_RESPONSE',
            'Azure returned an invalid listing marker',
          );
        }
        marker = page.marker;
      } while (marker);
    },
    async deleteFileIfUnchanged(file, signal) {
      const etag = azureBlobEtag(file.version);
      if (!etag) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Azure conditional deletion requires an ETag',
        );
      }
      try {
        const response = await send('DELETE', file.path, 202, {
          signal,
          headers: { 'if-match': etag },
        });
        await buffer(response);
        return response.statusCode !== 404;
      } catch (error) {
        if (error instanceof AzureFileIOError && error.status === 412) {
          return false;
        }
        throw error;
      }
    },
  };
}
