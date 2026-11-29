import type { IncomingMessage } from 'node:http';
import { pipeline } from 'node:stream';
import type { Readable, Transform } from 'node:stream';
import { finished } from 'node:stream/promises';
import {
  createBrotliDecompress, createUnzip, createZstdDecompress,
} from 'node:zlib';
import { IcebergError, getIcebergErrorCode } from '../../errors.js';
import { sendHttpRequest } from './cloud-request.js';
import {
  httpReadTooLarge, maxHttpReadBytes, type HttpFileResponse,
} from './read-response.js';

const downloadTimeoutMs = 300_000;

function header(response: IncomingMessage, name: string): string | undefined {
  const value = response.headers[name];
  return typeof value === 'string' ? value : value?.join(', ');
}

function decodedBody(response: IncomingMessage): Readable {
  const encoding = header(response, 'content-encoding');
  if (!encoding || encoding.toLowerCase() === 'identity') {
    return response;
  }
  const codings = encoding.toLowerCase().split(',').reverse();
  if (codings.length > 5) {
    response.destroy();
    throw new TypeError('HTTP storage returned too many content encodings');
  }
  const transforms: Transform[] = [];
  for (const coding of codings) {
    switch (coding.trim()) {
      case 'gzip':
      case 'x-gzip':
      case 'deflate':
        transforms.push(createUnzip());
        break;
      case 'br':
        transforms.push(createBrotliDecompress());
        break;
      case 'zstd':
        transforms.push(createZstdDecompress());
        break;
      default:
        for (const transform of transforms) {
          transform.destroy();
        }
        return response;
    }
  }
  const last = transforms.at(-1);
  if (last) {
    pipeline([response, ...transforms], () => {});
    return last;
  }
  return response;
}

function unexpectedRangeLength(): IcebergError<'INVALID_RESPONSE'> {
  return new IcebergError(
    'INVALID_RESPONSE', 'HTTP storage returned an unexpected byte count',
  );
}

async function readBytes(body: Readable, length?: number): Promise<Uint8Array> {
  const incoming: AsyncIterable<unknown, unknown, unknown> = body;
  const chunks: Uint8Array[] = [];
  let result: Uint8Array | undefined;
  let offset = 0;
  try {
    for await (const chunk of incoming) {
      if (!Buffer.isBuffer(chunk)) {
        throw new TypeError('Invalid HTTP storage body');
      }
      if (length === undefined) {
        if (chunk.byteLength > maxHttpReadBytes - offset) {
          throw httpReadTooLarge();
        }
        chunks.push(chunk);
      } else {
        if (chunk.byteLength > length - offset) {
          throw unexpectedRangeLength();
        }
        (result ??= new Uint8Array(length)).set(chunk, offset);
      }
      offset += chunk.byteLength;
    }
  } catch (cause) {
    if (
      cause instanceof RangeError ||
      getIcebergErrorCode(cause) === 'INVALID_RESPONSE'
    ) {
      throw cause;
    }
    throw new TypeError('HTTP storage response interrupted', { cause });
  }
  if (length !== undefined && (offset !== length || !result)) {
    throw unexpectedRangeLength();
  }
  if (result) {
    return result;
  }
  const bytes = new Uint8Array(offset);
  let start = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, start);
    start += chunk.byteLength;
  }
  return bytes;
}

export async function requestHttpRead(
  url: URL,
  method: 'GET' | 'HEAD',
  range: string | undefined,
  signal: AbortSignal | undefined,
): Promise<HttpFileResponse> {
  const acceptedEncodings = url.protocol === 'https:'
    ? 'br, gzip, deflate' : 'gzip, deflate';
  const headers = {
    'accept-encoding': range === undefined && method === 'GET'
      ? acceptedEncodings : 'identity',
    ...(range !== undefined && { range }),
  };
  let response: IncomingMessage;
  try {
    response = await sendHttpRequest(
      url, { method, headers, signal, downloadTimeoutMs }, true,
    );
    if (method === 'HEAD') {
      response.resume();
      await finished(response, { cleanup: true });
    }
  } catch (cause) {
    throw new TypeError('HTTP storage request failed', { cause });
  }
  return {
    status: response.statusCode ?? 0,
    header: (name) => header(response, name),
    read: (length) => readBytes(
      length === undefined ? decodedBody(response) : response, length,
    ),
    cancel() {
      if (method !== 'HEAD') {
        response.destroy();
      }
    },
  };
}
