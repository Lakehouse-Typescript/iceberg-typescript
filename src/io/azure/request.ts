import { request as httpRequest } from 'node:http';
import type { IncomingMessage } from 'node:http';
import { request as httpsRequest } from 'node:https';
import type {
  AzureFileIOOptions, AzureStorageCredentials,
} from './file-io.js';
import {
  azureDirectory, azureLocation, type AzureLocation,
} from './location.js';
import { AzureFileIOError } from './request-error.js';
import { IcebergError } from '../../errors.js';
import { combineReadSignals } from '../files/file-io.js';
import { setDownloadTimeout } from '../http/download-timeout.js';

const sasParameters = new Set([
  'sv',
  'ss',
  'srt',
  'sp',
  'st',
  'se',
  'sip',
  'spr',
  'sig',
  'si',
  'sr',
  'skoid',
  'sktid',
  'skt',
  'ske',
  'sks',
  'skv',
  'saoid',
  'suoid',
  'scid',
  'sdd',
  'ses',
  'rscc',
  'rscd',
  'rsce',
  'rscl',
  'rsct',
  'skdutid',
  'sduoid',
]);

export function sasQuery(value: string): string {
  const query = value.replace(/^\?/, '');
  if (!/^[\x21-\x7e]+$/.test(query) || /[#;]/.test(query)) {
    throw new IcebergError('AUTHENTICATION_FAILED', 'Invalid Azure SAS token');
  }
  const params = new URLSearchParams(query);
  if (
    !params.get('sig') ||
    [...params.keys()].some(
      (key) => !sasParameters.has(key) || params.getAll(key).length !== 1,
    )
  ) {
    throw new IcebergError('AUTHENTICATION_FAILED', 'Invalid Azure SAS token');
  }
  return query;
}

interface AzureSendOptions {
  headers?: Record<string, string>;
  signal?: AbortSignal | undefined;
  bytes?: Uint8Array;
  query?: URLSearchParams;
  listing?: boolean;
  cleanup?: boolean;
  download?: boolean;
}

function applyAzureCredentials(
  path: string,
  headers: Record<string, string>,
  credentials: AzureStorageCredentials | undefined,
  parameters: string | undefined,
): string {
  if (
    typeof credentials?.sasToken === 'string' &&
    credentials.token === undefined
  ) {
    return path + (parameters ? '&' : '?') + sasQuery(credentials.sasToken);
  } else if (
    typeof credentials?.token === 'string' &&
    credentials.sasToken === undefined &&
    /^[\x21-\x7e]+$/.test(credentials.token)
  ) {
    headers.authorization = 'Bearer ' + credentials.token;
  } else {
    throw new IcebergError(
      'AUTHENTICATION_FAILED',
      'Expected Azure SAS or bearer credentials',
    );
  }
  return path;
}

export function azureSender(
  options: AzureFileIOOptions,
  endpoint: (address: AzureLocation) => URL,
  timeoutMs: number,
  credentialsFor: (location: string) =>
    AzureStorageCredentials | Promise<AzureStorageCredentials> | undefined,
) {
  return async (
    method: 'GET' | 'HEAD' | 'PUT' | 'DELETE',
    location: string,
    expected: number,
    {
      headers = {},
      signal,
      bytes,
      query,
      listing,
      cleanup,
      download,
    }: AzureSendOptions = {},
  ): Promise<IncomingMessage> => {
    const requestSignal = combineReadSignals(
      cleanup ? undefined : options.signal,
      signal,
    );
    requestSignal?.throwIfAborted();
    const address = listing
      ? azureDirectory(location)
      : azureLocation(location);
    const service = endpoint(address);
    const credentials = await credentialsFor(location);
    let path = service.pathname + encodeURIComponent(address.container);
    if (!listing) {
      path += '/' + address.name.split('/').map(encodeURIComponent).join('/');
    }
    const parameters = query?.toString();
    if (parameters) {
      path += '?' + parameters;
    }
    if (options.credentials !== undefined) {
      path = applyAzureCredentials(path, headers, credentials, parameters);
    }
    const transportSignal = combineReadSignals(
      requestSignal, download ? undefined : AbortSignal.timeout(timeoutMs),
    );
    transportSignal?.throwIfAborted();
    const transport =
      service.protocol === 'https:' ? httpsRequest : httpRequest;
    const response = await new Promise<IncomingMessage>((resolve, reject) => {
      const request = transport(
        service,
        {
          method,
          path,
          signal: transportSignal,
          headers: {
            ...headers,
            'x-ms-version': '2024-11-04',
            'x-ms-date': new Date().toUTCString(),
            'accept-encoding': 'identity',
          },
          // Let the upload code handle an ambiguous response from a mutation.
          ...(process.versions.deno &&
            method !== 'GET' &&
            method !== 'HEAD' && { agent: false }),
        },
        resolve,
      );
      request.once('error', reject);
      if (download) {
        setDownloadTimeout(request, timeoutMs);
      }
      request.end(bytes);
    }).catch((error: unknown) => {
      requestSignal?.throwIfAborted();
      throw error;
    });
    const status = response.statusCode ?? 0;
    if (status === expected || (method === 'DELETE' && status === 404)) {
      return response;
    }
    const code = response.headers['x-ms-error-code'];
    response.destroy();
    throw new AzureFileIOError(
      status,
      typeof code === 'string' && /^[A-Za-z0-9]+$/.test(code)
        ? code
        : undefined,
      method,
    );
  };

}
