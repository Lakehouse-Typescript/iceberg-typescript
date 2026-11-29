import type { IncomingMessage } from 'node:http';
import { buffer } from 'node:stream/consumers';
import { azureBlobEtag, matchesAzureBlockList } from './block-upload.js';
import { AzureFileIOError } from './request-error.js';
import { IcebergError } from '../../errors.js';
import type { azureSender } from './request.js';

type SendAzure = ReturnType<typeof azureSender>;

export function azureBlobPut(send: SendAzure) {
  return (location: string, bytes: Uint8Array, signal?: AbortSignal) =>
    send('PUT', location, 201, {
      signal,
      bytes,
      headers: {
        'content-type': 'application/octet-stream',
        'content-length': String(bytes.byteLength),
        'x-ms-blob-type': 'BlockBlob',
        'if-none-match': '*',
      },
    });
}

export function azureUploadOperations(
  send: SendAzure,
  put: ReturnType<typeof azureBlobPut>,
) {
  const completedTag = async (response: IncomingMessage): Promise<string> => {
    const etag = azureBlobEtag(response.headers.etag);
    await buffer(response);
    if (!etag) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Azure returned an invalid ETag for the uploaded blob',
      );
    }
    return etag;
  };
  return {
    async stage(
      path: string,
      id: string,
      bytes: Uint8Array,
      signal?: AbortSignal,
    ): Promise<void> {
      await buffer(
        await send('PUT', path, 201, {
          signal,
          bytes,
          query: new URLSearchParams({ comp: 'block', blockid: id }),
          headers: { 'content-length': String(bytes.length) },
        }),
      );
    },
    async commit(
      path: string,
      ids: readonly string[],
      signal?: AbortSignal,
    ): Promise<string> {
      const bytes = Buffer.from(
        '<?xml version="1.0" encoding="utf-8"?><BlockList>' +
          ids.map((id) => '<Uncommitted>' + id + '</Uncommitted>').join('') +
          '</BlockList>',
      );
      return completedTag(
        await send('PUT', path, 201, {
          signal,
          bytes,
          query: new URLSearchParams({ comp: 'blocklist' }),
          headers: {
            'content-type': 'application/xml',
            'content-length': String(bytes.length),
            'x-ms-blob-content-type': 'application/octet-stream',
            'if-none-match': '*',
          },
        }),
      );
    },
    async confirm(
      path: string,
      ids: readonly string[],
      size: bigint,
      signal?: AbortSignal,
    ): Promise<string | undefined> {
      const response = await send('GET', path, 200, {
        signal,
        query: new URLSearchParams({
          comp: 'blocklist',
          blocklisttype: 'committed',
        }),
      });
      const body = await buffer(response);
      if (
        response.headers['x-ms-blob-content-length'] === String(size) &&
        matchesAzureBlockList(body.toString('utf8'), ids)
      ) {
        return azureBlobEtag(response.headers.etag);
      }
    },
    async put(
      path: string,
      bytes: Uint8Array,
      signal?: AbortSignal,
    ): Promise<string> {
      return completedTag(await put(path, bytes, signal));
    },
    async remove(path: string, tag: string): Promise<void> {
      try {
        await buffer(
          await send('DELETE', path, 202, {
            cleanup: true,
            headers: { 'if-match': tag },
          }),
        );
      } catch (error) {
        if (!(error instanceof AzureFileIOError) || error.status !== 412) {
          throw error;
        }
      }
    },
  };

}
