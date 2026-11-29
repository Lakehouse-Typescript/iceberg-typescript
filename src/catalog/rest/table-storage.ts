import { Agent as HttpAgent } from 'node:http';
import { Agent as HttpsAgent } from 'node:https';
import { IcebergError } from '../../errors.js';
import type { CoreWritableFileIO, FileIO } from '../../io/file-io.js';
import { localFileIO } from '../../io/local/file-io.js';
import type {
  RestCatalogOptions,
  RestFileIOContext,
  RestTableResponse,
} from './types.js';

export type RestTableStorage = (
  table: RestTableResponse,
  context: RestFileIOContext,
  signal?: AbortSignal,
) => FileIO | Promise<FileIO>;

function unavailable(): never {
  throw new IcebergError(
    'ACCESS_DENIED',
    'No configured REST FileIO accepts this location',
  );
}

async function unavailableAsync(): Promise<never> {
  return unavailable();
}

const unavailableFileIO: CoreWritableFileIO = {
  read: unavailableAsync,
  readRange: unavailableAsync,
  size: unavailableAsync,
  write: unavailableAsync,
  createWriter: unavailableAsync,
  delete: unavailableAsync,
  listFiles: unavailable,
  deleteFileIfUnchanged: unavailableAsync,
};

export function createRestTableStorage(
  options: RestCatalogOptions,
  properties: Readonly<Record<string, string>>,
): RestTableStorage {
  let s3Agents: { httpAgent: HttpAgent; httpsAgent: HttpsAgent } | undefined;
  return async (table, context, signal) => {
    let io =
      options.allowLocalFileIO === true ? localFileIO : unavailableFileIO;
    if (options.azure) {
      const { restAzureFileIO } = await import('./providers/azure.js');
      const timeoutMs = options.azure.timeoutMs ?? options.timeoutMs;
      io = restAzureFileIO(
        io,
        table,
        context,
        properties,
        {
          ...options.azure,
          ...(timeoutMs !== undefined && { timeoutMs }),
        },
        signal,
      );
    }
    if (options.gcs) {
      const { restGcsFileIO } = await import('./providers/gcs.js');
      const endpoint =
        options.gcs.endpoint ?? options.properties?.['gcs.service.host'];
      const timeoutMs = options.gcs.timeoutMs ?? options.timeoutMs;
      io = restGcsFileIO(
        io,
        table,
        context,
        properties,
        {
          ...options.gcs,
          ...(endpoint !== undefined && { endpoint }),
          ...(timeoutMs !== undefined && { timeoutMs }),
        },
        signal,
      );
    }
    if (!options.s3) {
      return io;
    }
    const { restS3FileIO } = await import('./providers/s3.js');
    const endpoint = options.s3.endpoint ?? options.properties?.['s3.endpoint'];
    const timeoutMs = options.s3.timeoutMs ?? options.timeoutMs;
    const s3Options = {
      ...options.s3,
      ...(timeoutMs !== undefined && { timeoutMs }),
      ...(endpoint !== undefined && { endpoint }),
    };
    // Keep a pool for the catalog while each S3 binding retains its own
    // credentials and signer.
    s3Agents ??= {
      httpAgent: new HttpAgent({ keepAlive: true, maxSockets: 50 }),
      httpsAgent: new HttpsAgent({ keepAlive: true, maxSockets: 50 }),
    };
    return restS3FileIO(
      io,
      table,
      context,
      properties,
      s3Options,
      s3Agents,
      signal,
    );
  };
}
