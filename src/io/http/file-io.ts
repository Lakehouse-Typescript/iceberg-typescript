import { isTransientHttpStatus } from '../../runtime/retry-timing.js';
import { setTimeout as delay } from 'node:timers/promises';
import { IcebergError, withIcebergErrorCode } from '../../errors.js';
import {
  checkedRangeReader,
  combineReadSignals,
  contentRangeSize,
  storageHttpErrorCode,
} from '../files/file-io.js';
import type { FileIO, WritableFileIO } from '../files/file-io.js';
import { httpReadRequest } from './read-request.js';
import {
  httpReadTooLarge, maxHttpReadBytes, type HttpFileResponse,
} from './read-response.js';
import { millisecondsPerSecond } from '../../units/time.js';

type HttpMethod = 'GET' | 'HEAD' | 'PUT' | 'DELETE';
const cacheableHttpReaders = new WeakMap<FileIO, FileIO['read']>();
const initialHttpRetryDelayMs = millisecondsPerSecond / 10;
const maximumHttpRetryDelayMs = millisecondsPerSecond;

export function allowsHttpManifestListCache(io: FileIO): boolean {
  return cacheableHttpReaders.get(io) === io.read;
}

export interface HttpFileIOOptions {
  /**
   * Resolves a table file location to its HTTP URL, including any signed query
   * string.
   */
  resolve?(
    location: string,
    method: HttpMethod,
  ): string | URL | Promise<string | URL>;
  /** Supply Fetch for requests using a custom dispatcher or instrumentation. */
  fetch?: (url: URL, init: RequestInit) => Promise<Response>;
  signal?: AbortSignal;
  /** Additional attempts for reads and conditional writes. Defaults to 3. */
  retries?: number;
  /** The storage endpoint must honor If-None-Match on PUT. */
  writable?: boolean;
}

async function closeResponse(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => {});
}

function fetchedResponse(response: Response): HttpFileResponse {
  return {
    status: response.status,
    redirected: response.redirected,
    header: (name) => response.headers.get(name) ?? undefined,
    async read(length) {
      return length === undefined
        ? fullBytes(response)
        : rangeBytes(response, length);
    },
    cancel: () => closeResponse(response),
  };
}

async function fullBytes(response: Response): Promise<Uint8Array> {
  const reader = response.body?.getReader();
  if (!reader) {
    return new Uint8Array();
  }
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        const result = new Uint8Array(bytes);
        let offset = 0;
        for (const chunk of chunks) {
          result.set(chunk, offset);
          offset += chunk.byteLength;
        }
        return result;
      }
      if (value.byteLength > maxHttpReadBytes - bytes) {
        throw httpReadTooLarge();
      }
      chunks.push(value);
      bytes += value.byteLength;
    }
  } catch (error) {
    void reader.cancel(error).catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

async function rangeBytes(
  response: Response,
  length: number,
): Promise<Uint8Array> {
  const reader = response.body?.getReader();
  if (!reader) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'HTTP storage returned an empty byte range',
    );
  }
  let offset = 0;
  try {
    const bytes = new Uint8Array(length);
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) {
        break;
      }
      if (chunk.value.byteLength > length - offset) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'HTTP storage returned an unexpected byte count',
        );
      }
      bytes.set(chunk.value, offset);
      offset += chunk.value.byteLength;
    }
    if (offset !== length) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'HTTP storage returned an unexpected byte count',
      );
    }
    return bytes;
  } catch (error) {
    await reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}

function httpStorageUrl(value: string | URL): URL {
  const url = new URL(value);
  if (
    (url.protocol !== 'https:' && url.protocol !== 'http:') ||
    url.username ||
    url.password ||
    url.hash
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid HTTP storage URL');
  }
  return url;
}

function httpRequester(options: HttpFileIOOptions, retries: number) {
  const fetchFile = options.fetch ?? ((url, init) => fetch(url, init));

  return async function request<T>(
    location: string,
    method: HttpMethod,
    expected: readonly number[],
    receive: (response: HttpFileResponse) => T | Promise<T>,
    signal?: AbortSignal,
    init?: { headers: Record<string, string>; body?: Uint8Array<ArrayBuffer> },
  ): Promise<T> {
    const active =
      method === 'DELETE' ? signal : combineReadSignals(options.signal, signal);
    const limit = method === 'DELETE' ? 0 : retries;
    for (let attempt = 0; ; attempt++) {
      active?.throwIfAborted();
      const url = httpStorageUrl(
        options.resolve ? await options.resolve(location, method) : location,
      );
      active?.throwIfAborted();
      try {
        const native = !options.fetch && (method === 'GET' || method === 'HEAD')
          ? httpReadRequest(url, method, init?.headers.range, active)
          : undefined;
        const response = native ? await native : fetchedResponse(
          await fetchFile(url, {
            ...init,
            method,
            credentials: 'omit',
            redirect: 'manual',
            ...(active && { signal: active }),
          }),
        );
        if (!response.redirected && expected.includes(response.status)) {
          return await receive(response);
        }
        await response.cancel();
        if (
          attempt >= limit ||
          response.redirected ||
          !isTransientHttpStatus(response.status)
        ) {
          throw new IcebergError(
            storageHttpErrorCode(response.status),
            `HTTP storage ${method} returned ${response.status}`,
          );
        }
      } catch (error) {
        active?.throwIfAborted();
        if (attempt >= limit || !(error instanceof TypeError)) {
          throw error;
        }
      }
      const backoff = Math.min(
        maximumHttpRetryDelayMs,
        initialHttpRetryDelayMs * 2 ** attempt,
      );
      try {
        await delay(backoff * (0.5 + Math.random() / 2), undefined, {
          signal: active,
        });
      } finally {
        active?.throwIfAborted();
      }
    }
  };
}

async function readRangeResponse(
  response: HttpFileResponse,
  offset: bigint,
  end: bigint,
  length: number,
  expectedSize: bigint | undefined,
): Promise<Uint8Array> {
  const total = contentRangeSize(
    response.header('content-range'),
    offset,
    end,
  );
  const size = response.header('content-length');
  const encoding = response.header('content-encoding');
  const unexpectedSize =
    total !== undefined && expectedSize !== undefined && total !== expectedSize;
  if (
    total === undefined ||
    (size !== undefined && size !== String(length)) ||
    (encoding !== undefined && encoding.toLowerCase() !== 'identity') ||
    unexpectedSize
  ) {
    await response.cancel();
    throw new IcebergError(
      unexpectedSize ? 'CORRUPT_DATA' : 'INVALID_RESPONSE',
      unexpectedSize
        ? 'Unexpected length for HTTP data file'
        : 'HTTP storage returned an unexpected byte range',
    );
  }
  return response.read(length);
}

export function createHttpFileIO(
  options: HttpFileIOOptions & { writable: true },
): WritableFileIO;
export function createHttpFileIO(options?: HttpFileIOOptions): FileIO;
export function createHttpFileIO(options: HttpFileIOOptions = {}): FileIO {
  const retries = options.retries ?? 3;
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw withIcebergErrorCode(
      new RangeError('HTTP storage retries must be a nonnegative integer'),
      'INVALID_ARGUMENT',
    );
  }
  const request = httpRequester(options, retries);
  const reader: FileIO = {
    read(location, signal) {
      return request(
        location,
        'GET',
        [200],
        (response) => response.read(),
        signal,
      );
    },
    size(location, signal) {
      return request(
        location,
        'HEAD',
        [200],
        (response) => {
          const length = response.header('content-length');
          if (length === undefined || !/^\d+$/.test(length)) {
            throw new IcebergError(
              'INVALID_RESPONSE',
              'HTTP storage response is missing a valid Content-Length',
            );
          }
          return BigInt(length);
        },
        signal,
      );
    },
    readRange: checkedRangeReader(
      async (location, offset, length, expectedSize, signal) => {
        combineReadSignals(options.signal, signal)?.throwIfAborted();
        if (offset < 0n || !Number.isSafeInteger(length) || length < 0) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Invalid HTTP storage byte range',
          );
        }
        if (length === 0) {
          return new Uint8Array(0);
        }
        const end = offset + BigInt(length) - 1n;
        return request(
          location,
          'GET',
          [206],
          (response) =>
            readRangeResponse(response, offset, end, length, expectedSize),
          signal,
          { headers: { range: `bytes=${offset}-${end}` } },
        );
      },
    ),
  };
  if (!options.writable) {
    if (!options.signal) {
      cacheableHttpReaders.set(reader, reader.read);
    }
    return reader;
  }

  const writer: WritableFileIO = {
    ...reader,
    async write(location, bytes, signal) {
      const body =
        bytes.buffer instanceof ArrayBuffer
          ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
          : Uint8Array.from(bytes);
      await request(
        location, 'PUT', [200, 201, 204], (response) => response.cancel(),
        signal, { body, headers: { 'if-none-match': '*' } },
      );
    },
    async delete(location) {
      await request(
        location, 'DELETE', [200, 204, 404], (response) => response.cancel(),
      );
    },
  };
  if (!options.signal) {
    cacheableHttpReaders.set(writer, writer.read);
  }
  return writer;
}
