import { IcebergError } from '../../errors.js';
import { discardGcsResponse, type gcsRequest } from './request.js';
import { gcsUploadedGeneration } from './resumable.js';
import type { GcsLocation } from './location.js';

export function gcsUploadOperations(
  base: URL,
  send: ReturnType<typeof gcsRequest>,
  urlFor: (object: GcsLocation, upload?: 'media' | 'resumable') => URL,
  put: (
    object: GcsLocation, bytes: Uint8Array, signal?: AbortSignal,
  ) => ReturnType<ReturnType<typeof gcsRequest>>,
) {
  return {
    async open(object: GcsLocation, signal?: AbortSignal): Promise<URL> {
      const start = urlFor(object, 'resumable');
      const response = await send('POST', start, {
        signal,
        bytes: Buffer.from('{}'),
        headers: {
          'content-type': 'application/json',
          'content-length': '2',
          'x-upload-content-type': 'application/octet-stream',
        },
      });
      const location = response.headers.location;
      await discardGcsResponse(response);
      const session = location && URL.canParse(location, start)
        ? new URL(location, start)
        : undefined;
      if (!session) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'GCS returned an invalid resumable upload URL',
        );
      }
      if (
        session.origin !== base.origin ||
        session.username ||
        session.password ||
        session.hash
      ) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'GCS returned a resumable upload URL outside the configured endpoint',
        );
      }
      return session;
    },
    async put(
      object: GcsLocation,
      bytes: Uint8Array,
      signal?: AbortSignal,
    ): Promise<string> {
      return gcsUploadedGeneration(
        await put(object, bytes, signal),
        object,
        BigInt(bytes.length),
      );
    },
    async remove(object: GcsLocation, generation: string): Promise<void> {
      const url = urlFor(object);
      url.searchParams.set('ifGenerationMatch', generation);
      await discardGcsResponse(
        await send('DELETE', url, { cleanup: true, accept: [412] }),
      );
    },
  };
}
