import { storageEndpoint } from '../../metadata/location.js';
import { IcebergError } from '../../errors.js';
import { combineReadSignals } from '../files/file-io.js';
import type { ObjectStoreFileIO } from '../types.js';
import type { StagedFileWriter } from '../files/file-io.js';
import {
  discardGcsResponse,
  gcsRequest,
} from './request.js';
import {
  gcsResumableWriter,
  resumableSettings,
} from './resumable.js';
import type { GcsResumableOptions, GcsUploadRequest } from './resumable.js';
import { gcsLocation, type GcsLocation } from './location.js';
import { gcsListingOperations } from './listing.js';
import { gcsReadOperations } from './read.js';
import { gcsUploadOperations } from './uploads.js';

export { gcsDirectory, gcsLocation, isGcsLocation }
  from './location.js';
export type { GcsLocation } from './location.js';
export { GcsFileIOError } from './request.js';

export interface GcsFileIOOptions {
  endpoint?: string | URL;
  token?: string | (() => string | Promise<string>);
  userProject?: string;
  /** Cloud KMS key resource name for new objects. */
  kmsKeyName?: string;
  signal?: AbortSignal;
  /** Limits object read setup and stalls, and the full time for other calls. */
  timeoutMs?: number;
  /**
   * Enables create-only resumable uploads. Custom endpoints require explicit
   * opt-in.
   */
  resumable?: boolean | GcsResumableOptions;
}

export interface GcsFileIO extends ObjectStoreFileIO {}

export function gcsEndpoint(
  value: string | URL = 'https://storage.googleapis.com',
): URL {
  return storageEndpoint(value, 'GCS');
}

export function createGcsFileIO(options: GcsFileIOOptions = {}): GcsFileIO {
  return gcsFileIOBinding(options).io;
}

/**
 * Authenticated requests can use freshly vended credentials while a session
 * retains its own URL.
 */
export function gcsFileIOBinding(options: GcsFileIOOptions) {
  const base = gcsEndpoint(options.endpoint);
  const settings = resumableSettings(options.resumable);
  const allowResumable =
    options.resumable !== undefined ||
    base.href === 'https://storage.googleapis.com/';
  const userProject = options.userProject;
  const kmsKeyName = options.kmsKeyName;
  if (kmsKeyName !== undefined && !kmsKeyName.trim()) {
    throw new IcebergError('INVALID_ARGUMENT', 'Empty GCS KMS key name');
  }
  const timeoutMs = options.timeoutMs ?? 30_000;
  if (
    !Number.isSafeInteger(timeoutMs) ||
    timeoutMs < 1 ||
    timeoutMs > 0xffffffff
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid GCS request timeout');
  }
  const send = gcsRequest(options.token, options.signal, timeoutMs);

  const urlFor = (object: GcsLocation, upload?: 'media' | 'resumable'): URL => {
    const path = `storage/v1/b/${encodeURIComponent(object.bucket)}/o`;
    const url = new URL(
      (() => {
        if (upload) {
          return `upload/${path}`;
        }
        if (object.name) {
          return `${path}/${encodeURIComponent(object.name)}`;
        }
        return path;
      })(),
      base,
    );
    if (userProject !== undefined) {
      url.searchParams.set('userProject', userProject);
    }
    if (upload) {
      url.searchParams.set('uploadType', upload);
      url.searchParams.set('name', object.name);
      url.searchParams.set('ifGenerationMatch', '0');
      if (kmsKeyName !== undefined) {
        url.searchParams.set('kmsKeyName', kmsKeyName);
      }
    }
    return url;
  };

  const put = (object: GcsLocation, bytes: Uint8Array, signal?: AbortSignal) =>
    send('POST', urlFor(object, 'media'), {
      signal,
      bytes,
      headers: {
        'content-type': 'application/octet-stream',
        'content-length': String(bytes.byteLength),
      },
    });
  const auth = gcsUploadOperations(base, send, urlFor, put);
  const createWriter = async (
    location: string,
    signal?: AbortSignal,
    authenticate: GcsUploadRequest = (request) => request(auth),
  ): Promise<StagedFileWriter | undefined> => {
    if (!allowResumable || !settings) {
      return;
    }
    const active = combineReadSignals(options.signal, signal);
    active?.throwIfAborted();
    return gcsResumableWriter(
      gcsLocation(location),
      settings,
      send,
      authenticate,
      active,
    );
  };

  const io: GcsFileIO = {
    ...gcsReadOperations(send, urlFor),
    async write(location, bytes, signal) {
      await discardGcsResponse(await put(gcsLocation(location), bytes, signal));
    },
    createWriter,
    async delete(location) {
      await discardGcsResponse(
        await send('DELETE', urlFor(gcsLocation(location))),
      );
    },
    ...gcsListingOperations(send, urlFor),
  };
  return { io, auth, createWriter };
}
