import { storageEndpoint } from '../../metadata/location.js';
import { IcebergError } from '../../errors.js';
import { buffer } from 'node:stream/consumers';
import {
  azureBlockWriter,
  blockUploadSettings,
} from './block-upload.js';
import type {
  AzureBlockUploadOptions,
  AzureUploadRequest,
} from './block-upload.js';
import {
  azureLocation,
  azureServiceHost,
  isAzureStorageHost,
} from './location.js';
import type { AzureLocation } from './location.js';
import { combineReadSignals } from '../files/file-io.js';
import type { ObjectStoreFileIO } from '../types.js';
import type { StagedFileWriter } from '../files/file-io.js';

import { azureListingOperations } from './listing.js';
import { azureReadOperations } from './read.js';
import { azureSender, sasQuery } from './request.js';
import {
  azureBlobPut, azureUploadOperations,
} from './uploads.js';

export { AzureFileIOError } from './request-error.js';

export type AzureStorageCredentials =
  { sasToken: string; token?: never } | { token: string; sasToken?: never };

export interface AzureFileIOOptions {
  /** Account-specific Blob service URLs, keyed by storage hostname. */
  endpoints?: Readonly<Record<string, string | URL>>;
  credentials?:
    | AzureStorageCredentials
    | ((
        location: string,
      ) => AzureStorageCredentials | Promise<AzureStorageCredentials>);
  signal?: AbortSignal;
  /** Limits object read setup and stalls, and the full time for other calls. */
  timeoutMs?: number;
  /**
   * Enables create-only block uploads. Custom endpoints require explicit
   * opt-in.
   */
  blockUpload?: boolean | AzureBlockUploadOptions;
}

export interface AzureFileIO extends ObjectStoreFileIO {}

export {
  azureDirectory,
  azureLocation,
  azureServiceHost,
  isAzureLocation,
  parseAzureLocation,
} from './location.js';
export type { AzureLocation } from './location.js';

export function azureEndpoint(value: string | URL): URL {
  return storageEndpoint(value, 'Azure Blob');
}

export function azureEndpointResolver(
  endpoints: AzureFileIOOptions['endpoints'],
) {
  const configured = new Map(
    Object.entries(endpoints ?? {}).map(([host, value]) => [
      azureServiceHost(host.toLowerCase()),
      azureEndpoint(value),
    ]),
  );
  return (location: AzureLocation): URL => {
    const host = azureServiceHost(location.host);
    const endpoint = configured.get(host);
    if (endpoint) {
      return endpoint;
    }
    if (!isAzureStorageHost(location.host)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Azure Blob endpoint requires explicit configuration for the ' +
          'storage host',
      );
    }
    return azureEndpoint('https://' + host);
  };
}

export function createAzureFileIO(
  options: AzureFileIOOptions = {},
): AzureFileIO {
  return azureFileIOBinding(options).io;
}

/**
 * A catalog can reselect its credentials between authenticated block requests.
 */
export function azureFileIOBinding(options: AzureFileIOOptions) {
  const endpoint = azureEndpointResolver(options.endpoints);
  const settings = blockUploadSettings(options.blockUpload);
  const timeoutMs = options.timeoutMs ?? 30_000;
  if (
    !Number.isSafeInteger(timeoutMs) ||
    timeoutMs < 1 ||
    timeoutMs > 0xffffffff
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Azure request timeout');
  }
  const credentialsFor = (location: string) =>
    typeof options.credentials === 'function'
      ? options.credentials(location)
      : options.credentials;

  const send = azureSender(options, endpoint, timeoutMs, credentialsFor);
  const put = azureBlobPut(send);
  const operations = azureUploadOperations(send, put);

  const createWriter = async (
    location: string,
    signal?: AbortSignal,
    run: AzureUploadRequest = (operation) => operation(operations),
  ): Promise<StagedFileWriter | undefined> => {
    if (!settings) {
      return;
    }
    const active = combineReadSignals(options.signal, signal);
    active?.throwIfAborted();
    const address = azureLocation(location);
    if (
      options.blockUpload === undefined &&
      (!isAzureStorageHost(address.host) ||
        endpoint(address).href !==
          'https://' + azureServiceHost(address.host) + '/')
    ) {
      return;
    }
    const credentials = await credentialsFor(location);
    if (typeof credentials?.sasToken === 'string') {
      const permissions = new URLSearchParams(
        sasQuery(credentials.sasToken),
      ).get('sp');
      if (
        permissions === null
          ? options.blockUpload === undefined
          : !permissions.includes('w')
      ) {
        return;
      }
    }
    active?.throwIfAborted();
    return azureBlockWriter(location, settings, run, active);
  };

  const io: AzureFileIO = {
    ...azureReadOperations(send),
    async write(location, bytes, signal) {
      await buffer(await put(location, bytes, signal));
    },
    createWriter,
    async delete(location) {
      await buffer(await send('DELETE', location, 202));
    },
    ...azureListingOperations(send),
  };
  return { io, operations, createWriter };
}
