import { encodeComponent } from '../locations/uri-component.js';
import type { S3ClientConfig } from '@aws-sdk/client-s3';
import type { Agent as HttpAgent } from 'node:http';
import type { Agent as HttpsAgent } from 'node:https';
import type { HttpRequest } from '@smithy/protocol-http';
import { IcebergError } from '../../errors.js';
import { combineReadSignals } from '../files/file-io.js';
import type {
  StagedFileWriter,
} from '../files/file-io.js';
import {
  s3MultipartWriter,
  s3PartSize,
} from './multipart.js';
import {
  createS3Upload, finishS3Upload, s3UploadHeaders,
} from './upload.js';
import type { S3Request } from './upload.js';
import { loadS3HttpRequest, loadS3Sdk } from './sdk.js';

import { s3DeleteOperations } from './delete.js';
import { s3ListingOperations } from './listing.js';
import { s3Endpoint, s3Location } from './location.js';
import { s3ReadOperations } from './read.js';
import type { S3FileIO, S3FileIOOptions } from './types.js';
import {
  defaultS3DeleteBatchSize,
  maxS3DeleteBatchSize,
} from './constants.js';

export { isS3Location, s3Directory, s3Endpoint, s3Location }
  from './location.js';
export type { S3Location } from './location.js';

function queryString(query: HttpRequest['query']): string {
  return Object.entries(query)
    .flatMap(([key, value]) =>
      (Array.isArray(value) ? value : [value]).map(
        (item) => encodeComponent(key) + '=' + encodeComponent(item ?? ''),
      ),
    )
    .join('&');
}

function remoteAuth(
  region: string,
  sign: NonNullable<S3FileIOOptions['signStorageRequest']>,
): NonNullable<S3ClientConfig['httpAuthSchemes']> {
  const HttpRequest = loadS3HttpRequest();
  return [
    {
      schemeId: 'aws.auth#sigv4',
      identityProvider: () => async () => ({}),
      signer: {
        async sign(input, _identity, properties) {
          const request = HttpRequest.clone(input);
          const method = request.method;
          if (
            method !== 'GET' &&
            method !== 'HEAD' &&
            method !== 'PUT' &&
            method !== 'DELETE'
          ) {
            throw new IcebergError(
              'UNSUPPORTED_FEATURE',
              'Unsupported S3 signing method',
            );
          }
          // This SDK telemetry header is outside the remote signing protocol.
          delete request.headers['x-amz-user-agent'];
          if (method === 'PUT') {
            request.headers['x-amz-content-sha256'] = 'UNSIGNED-PAYLOAD';
          }
          const hostname =
            request.hostname.includes(':') && !request.hostname.startsWith('[')
              ? '[' + request.hostname + ']'
              : request.hostname;
          const origin =
            request.protocol +
            '//' +
            hostname +
            (request.port === undefined ? '' : ':' + request.port);
          const query = queryString(request.query);
          const uri = origin + request.path + (query ? '?' + query : '');
          const signed = await sign({
            uri,
            method,
            region:
              typeof properties.signingRegion === 'string'
                ? properties.signingRegion
                : region,
            headers: Object.fromEntries(
              Object.entries(request.headers).map(([name, value]) => [
                name,
                [value],
              ]),
            ),
            provider: 's3',
          });
          const parts = /^(https?:\/\/[^/?#]+)(\/[^?#]*)?(?:\?([^#]*))?$/i.exec(
            signed.uri,
          );
          const [, signedOrigin, signedPath, signedQuery] = parts ?? [];
          if (signedPath !== request.path) {
            throw new IcebergError(
              'INVALID_RESPONSE',
              'Remote signing changed the S3 object path',
            );
          }
          if (
            !signedOrigin ||
            s3Endpoint(signedOrigin).origin !== new URL(origin).origin
          ) {
            throw new IcebergError(
              'INVALID_RESPONSE',
              'Remote signing changed the S3 endpoint',
            );
          }
          const params = new Map<string, string[]>();
          for (const [name, value] of new URLSearchParams(signedQuery)) {
            const values = params.get(name) ?? [];
            values.push(value);
            params.set(name, values);
          }
          request.query = Object.fromEntries(params);
          const headers = Object.fromEntries(
            Object.entries(signed.headers).map(([name, values]) => [
              name.toLowerCase(),
              values.join(', '),
            ]),
          );
          request.headers = {
            ...headers,
            ...Object.fromEntries(
              Object.entries(request.headers).map(([name, value]) => [
                name.toLowerCase(),
                value,
              ]),
            ),
          };
          return request;
        },
      },
    },
  ];
}

export interface S3HttpAgents {
  httpAgent: HttpAgent;
  httpsAgent: HttpsAgent;
}

function s3ClientConfig(
  options: S3FileIOOptions,
  agents: S3HttpAgents | undefined,
): S3ClientConfig {
  const timeoutMs = options.timeoutMs ?? 30_000;
  if (
    !Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 0x7fffffff
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid S3 request timeout');
  }
  const region = options.region ?? 'us-east-1';
  const credentials = options.credentials;
  return {
    region,
    forcePathStyle: options.pathStyle ?? false,
    followRegionRedirects: options.crossRegion ?? false,
    requestChecksumCalculation: 'WHEN_REQUIRED',
    requestHandler: {
      ...agents,
      connectionTimeout: timeoutMs,
      socketTimeout: timeoutMs,
    },
    ...(options.endpoint !== undefined && {
      endpoint: s3Endpoint(options.endpoint).href,
    }),
    ...(options.signStorageRequest
      ? {
          httpAuthSchemes: remoteAuth(region, options.signStorageRequest),
          credentials: { accessKeyId: 'remote', secretAccessKey: 'remote' },
        }
      : credentials !== undefined && {
          credentials:
            typeof credentials === 'function'
              ? async () => credentials()
              : credentials,
        }),
  };
}

export function createS3FileIO(options: S3FileIOOptions = {}): S3FileIO {
  return s3FileIOBinding(options).io;
}

/**
 * Keeps the client available so a catalog can renew its credentials between
 * upload requests.
 */
export function s3FileIOBinding(
  options: S3FileIOOptions,
  agents?: S3HttpAgents,
) {
  const partSize = s3PartSize(options.multipart);
  const deleteBatchSize = options.deleteBatchSize ?? defaultS3DeleteBatchSize;
  if (
    !Number.isInteger(deleteBatchSize) ||
    deleteBatchSize < 1 ||
    deleteBatchSize > maxS3DeleteBatchSize
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `S3 delete batch size must be between 1 and ${maxS3DeleteBatchSize}`,
    );
  }
  const config = s3ClientConfig(options, agents);
  const sdk = loadS3Sdk();
  const { S3Client, PutObjectCommand } = sdk;
  const client = new S3Client(config);
  const customEndpoint = async () =>
    options.endpoint !== undefined ||
    Boolean(await client.config.serviceConfiguredEndpoint?.());
  const recoverUploads = async () =>
    options.uploadRecovery ??
      (!options.signStorageRequest && !(await customEndpoint()));
  const run: S3Request = (request) => request(client);
  const readOptions = (signal?: AbortSignal) => {
    const abortSignal = combineReadSignals(options.signal, signal);
    abortSignal?.throwIfAborted();
    return abortSignal && { abortSignal };
  };
  const listing = s3ListingOperations(sdk, client, readOptions);
  const deletes = s3DeleteOperations(
    sdk, client, options, deleteBatchSize, readOptions, listing,
  );
  const createWriter = async (
    location: string,
    signal?: AbortSignal,
    request: S3Request = run,
  ): Promise<StagedFileWriter | undefined> => {
    if (
      partSize === undefined ||
      options.signStorageRequest ||
      (options.multipart === undefined && (await customEndpoint()))
    ) {
      return;
    }
    const active = combineReadSignals(options.signal, signal);
    active?.throwIfAborted();
    const recover = await recoverUploads();
    active?.throwIfAborted();
    return s3MultipartWriter(
      s3Location(location), partSize, request, active, recover,
    );
  };
  const io: S3FileIO = {
    ...s3ReadOperations(sdk, client, readOptions),
    async write(location, bytes, signal) {
      const object = s3Location(location);
      const requestOptions = readOptions(signal);
      const upload = createS3Upload(await recoverUploads());
      requestOptions?.abortSignal.throwIfAborted();
      await finishS3Upload(
        sdk, object, bytes.byteLength, upload, run,
        requestOptions?.abortSignal,
        () => client.send(
          new PutObjectCommand({
            ...object,
            ...s3UploadHeaders(upload),
            Body: bytes,
            ContentLength: bytes.byteLength,
            IfNoneMatch: '*',
          }),
          requestOptions,
        ),
      );
    },
    createWriter,
    delete: deletes.delete,
    deleteFiles: deletes.deleteFiles,
    deletePrefix: deletes.deletePrefix,
    listFiles: listing.listFiles,
    deleteFileIfUnchanged: deletes.deleteFileIfUnchanged,
    destroy: () => client.destroy(),
  };
  return { io, client, createWriter };
}
