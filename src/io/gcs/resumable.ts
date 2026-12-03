import { withIcebergErrorCode, IcebergError } from '../../errors.js';
import type { IncomingMessage } from 'node:http';
import { buffer } from 'node:stream/consumers';
import type { StagedFileWriter } from '../files/file-io.js';
import { discardGcsResponse, GcsFileIOError } from './request.js';
import type { GcsRequest } from './request.js';
import type { GcsLocation } from './file-io.js';
import { isRecord } from '../../metadata/index.js';
import {
  isRetryableUploadError,
  waitForUploadRetry,
} from '../uploads/retry.js';
import { UploadBuffer } from '../uploads/buffer.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';

const alignment = 256 * bytesPerKibibyte;

export interface GcsResumableOptions {
  /** Chunk size in bytes, in multiples of 256 KiB. Defaults to 8 MiB. */
  chunkSizeBytes?: number;
  /** Additional requests allowed to recover each chunk. Defaults to 3. */
  retries?: number;
}

interface ResumableSettings {
  chunkSize: number;
  retries: number;
}

interface AuthenticatedUpload {
  open(object: GcsLocation, signal?: AbortSignal): Promise<URL>;
  put(
    object: GcsLocation,
    bytes: Uint8Array,
    signal?: AbortSignal,
  ): Promise<string>;
  remove(object: GcsLocation, generation: string): Promise<void>;
}

export type GcsUploadRequest = <T>(
  operation: (auth: AuthenticatedUpload) => Promise<T>,
) => Promise<T>;

export function resumableSettings(
  option: boolean | GcsResumableOptions | undefined,
): ResumableSettings | undefined {
  if (option === false) {
    return;
  }
  const chunkSize =
    typeof option === 'object'
      ? (option.chunkSizeBytes ?? 8 * bytesPerMebibyte)
      : 8 * bytesPerMebibyte;
  const retries = typeof option === 'object' ? (option.retries ?? 3) : 3;
  if (
    !Number.isSafeInteger(chunkSize) ||
    chunkSize < alignment ||
    chunkSize % alignment
  ) {
    throw withIcebergErrorCode(
      new RangeError(
        'GCS resumable chunk size must be a multiple of 256 KiB',
      ),
      'INVALID_ARGUMENT',
    );
  }
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw withIcebergErrorCode(
      new RangeError('GCS resumable retries must be a nonnegative integer'),
      'INVALID_ARGUMENT',
    );
  }
  return { chunkSize, retries };
}

export async function gcsUploadedGeneration(
  response: IncomingMessage,
  object: GcsLocation,
  size: bigint,
): Promise<string> {
  const value: unknown = JSON.parse((await buffer(response)).toString('utf8'));
  if (
    !isRecord(value) ||
    value.name !== object.name ||
    value.bucket !== object.bucket ||
    value.size !== String(size) ||
    typeof value.generation !== 'string' ||
    !/^[1-9]\d*$/.test(value.generation)
  ) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'GCS returned invalid metadata for the uploaded object',
    );
  }
  return value.generation;
}

async function acknowledgedBytes(response: IncomingMessage): Promise<bigint> {
  const range = response.headers.range;
  await discardGcsResponse(response);
  if (range === undefined) {
    return 0n;
  }
  const end = /^bytes=0-(\d+)$/.exec(range)?.[1];
  if (end === undefined) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'GCS returned an invalid resumable upload range',
    );
  }
  return BigInt(end) + 1n;
}

function assertCompleteChunk(
  response: Parameters<typeof gcsUploadedGeneration>[0],
  final: boolean,
): void {
  if (!final || (response.statusCode !== 200 && response.statusCode !== 201)) {
    response.destroy();
    throw new IcebergError(
      'INVALID_RESPONSE',
      'GCS delivered an unexpected resumable upload completion',
    );
  }
}

interface ResumableUpload {
  session: URL | undefined;
  generation: string | undefined;
  offset: bigint;
}

async function uploadResumableChunk(
  object: GcsLocation,
  url: URL,
  bytes: Uint8Array,
  state: ResumableUpload,
  final: boolean,
  retries: number,
  send: GcsRequest,
  signal?: AbortSignal,
): Promise<void> {
  const { offset } = state;
  const end = offset + BigInt(bytes.length);
  const total = final ? String(end) : '*';
  let acknowledged = offset;
  let probe = false;
  let failure: unknown;
  for (let attempt = 0; attempt <= retries; attempt++) {
    signal?.throwIfAborted();
    try {
      // GCS ignores duplicate bytes. Replay the full chunk when the remainder
      // would be unaligned.
      const from =
        final || (end - acknowledged) % BigInt(alignment) === 0n
          ? acknowledged
          : offset;
      const statusOnly = probe || acknowledged === end;
      const body = statusOnly
        ? undefined
        : bytes.subarray(Number(from - offset));
      const response = await send('PUT', url, {
        signal,
        anonymous: true,
        accept: [308],
        headers: {
          'content-length': String(body?.length ?? 0),
          'content-range': statusOnly
            ? `bytes */${total}`
            : `bytes ${from}-${end - 1n}/${total}`,
        },
        ...(body && { bytes: body }),
      });
      if (response.statusCode !== 308) {
        assertCompleteChunk(response, final);
        state.generation = await gcsUploadedGeneration(response, object, end);
        state.session = undefined;
        return;
      }
      const persisted = await acknowledgedBytes(response);
      if (persisted < acknowledged || persisted > end) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'GCS acknowledged bytes outside the resumable upload chunk',
        );
      }
      if (persisted === end && !final) {
        state.offset = end;
        return;
      }
      acknowledged = persisted;
      probe = false;
    } catch (error) {
      signal?.throwIfAborted();
      if (
        !isRetryableUploadError(
          error,
          error instanceof GcsFileIOError ? error.status : undefined,
        )
      ) {
        throw error;
      }
      failure = error;
      probe = true;
    }
    if (attempt < retries) {
      await waitForUploadRetry(attempt, signal);
    }
  }
  throw new IcebergError(
    'IO_FAILURE',
    'GCS did not confirm the resumable upload chunk',
    { cause: failure },
  );
}

export function gcsResumableWriter(
  object: GcsLocation,
  { chunkSize, retries }: ResumableSettings,
  send: GcsRequest,
  authenticate: GcsUploadRequest,
  signal?: AbortSignal,
): StagedFileWriter {
  const state: ResumableUpload = {
    session: undefined, generation: undefined, offset: 0n,
  };
  // GCS needs a final chunk even for exact multiples, so it can receive the
  // object length.
  const pending = new UploadBuffer(chunkSize, true);
  let closed = false;
  let aborting: Promise<void> | undefined;

  async function upload(bytes: Uint8Array, final: boolean): Promise<void> {
    const url = (state.session ??= await authenticate((auth) =>
      auth.open(object, signal),
    ));
    return uploadResumableChunk(
      object, url, bytes, state, final, retries, send, signal,
    );
  }

  async function abort(): Promise<void> {
    closed = true;
    pending.take();
    if (state.generation) {
      const owned = state.generation;
      await authenticate((auth) => auth.remove(object, owned));
    } else if (state.session) {
      await discardGcsResponse(
        await send('DELETE', state.session, {
          anonymous: true,
          cleanup: true,
          accept: [410, 499],
          headers: { 'content-length': '0' },
        }),
      );
    }
  }

  return {
    async append(bytes) {
      if (closed) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'GCS staged writer is closed',
        );
      }
      signal?.throwIfAborted();
      await pending.append(bytes, (chunk) => upload(chunk, false));
    },
    async finish() {
      if (closed) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'GCS staged writer is closed',
        );
      }
      closed = true;
      signal?.throwIfAborted();
      const tail = pending.take();
      if (state.session) {
        await upload(tail, true);
      } else {
        state.generation = await authenticate((auth) =>
          auth.put(object, tail, signal),
        );
      }
      signal?.throwIfAborted();
    },
    abort: () => (aborting ??= abort()),
  };
}
