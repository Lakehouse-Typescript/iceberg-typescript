import { withIcebergErrorCode, IcebergError } from '../../errors.js';
import { randomUUID } from 'node:crypto';
import { readAzureXml } from './xml.js';
import { AzureFileIOError } from './request-error.js';
import type { StagedFileWriter } from '../files/file-io.js';
import {
  isRetryableUploadError,
  waitForUploadRetry,
} from '../uploads/retry.js';
import { UploadBuffer } from '../uploads/buffer.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const maxBlocks = 50_000;

export interface AzureBlockUploadOptions {
  /** Size of each full block. Defaults to 8 MiB. */
  blockSizeBytes?: number;
  /** Additional attempts allowed to stage a block. Defaults to 3. */
  retries?: number;
}

interface BlockSettings {
  blockSize: number;
  retries: number;
}

interface AzureBlockOperations {
  stage(
    path: string,
    id: string,
    bytes: Uint8Array,
    signal?: AbortSignal,
  ): Promise<void>;
  commit(
    path: string,
    ids: readonly string[],
    signal?: AbortSignal,
  ): Promise<string>;
  confirm(
    path: string,
    ids: readonly string[],
    size: bigint,
    signal?: AbortSignal,
  ): Promise<string | undefined>;
  put(path: string, bytes: Uint8Array, signal?: AbortSignal): Promise<string>;
  remove(path: string, tag: string): Promise<void>;
}

export type AzureUploadRequest = <T>(
  operation: (io: AzureBlockOperations) => Promise<T>,
) => Promise<T>;

export function blockUploadSettings(
  option: boolean | AzureBlockUploadOptions | undefined,
): BlockSettings | undefined {
  if (option === false) {
    return;
  }
  const blockSize =
    typeof option === 'object'
      ? (option.blockSizeBytes ?? 8 * bytesPerMebibyte)
      : 8 * bytesPerMebibyte;
  const retries = typeof option === 'object' ? (option.retries ?? 3) : 3;
  if (
    !Number.isSafeInteger(blockSize) ||
    blockSize < 1 ||
    blockSize > 4000 * bytesPerMebibyte
  ) {
    throw withIcebergErrorCode(
      new RangeError(
        'Azure block size must be an integer from 1 byte through 4,000 MiB',
      ),
      'INVALID_ARGUMENT',
    );
  }
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw withIcebergErrorCode(
      new RangeError(
        'Azure block upload retries must be a nonnegative integer',
      ),
      'INVALID_ARGUMENT',
    );
  }
  return { blockSize, retries };
}

export function azureBlobEtag(value: string | undefined): string | undefined {
  if (!value) {
    return;
  }
  if (/^0x[0-9a-f]+$/i.test(value)) {
    return '"' + value + '"';
  }
  if (/^"[^"\r\n]+"$/.test(value)) {
    return value;
  }
}

/**
 * Match the ordered committed IDs. The upload's random prefix identifies the
 * file we staged.
 */
export function matchesAzureBlockList(
  xml: string,
  expected: readonly string[],
): boolean {
  const committed = 'BlockList/CommittedBlocks';
  const block = committed + '/Block';
  const namePath = block + '/Name';
  let found = false;
  let position = 0;
  let matches = true;
  let nameCount = 0;
  let name = '';
  readAzureXml(xml, 'Azure block list', {
    open(path) {
      if (path.length > 4) {
        return;
      }
      switch (path.join('/')) {
        case committed:
          matches &&= !found;
          found = true;
          break;
        case block:
          nameCount = 0;
          break;
        case namePath:
          nameCount++;
          name = '';
          break;
      }
    },
    text(path, value) {
      if (path.length === 4 && path.join('/') === namePath) {
        name += value;
      }
    },
    close(path) {
      if (path.length > 4) {
        return;
      }
      switch (path.join('/')) {
        case namePath:
          matches &&= name.trim() === expected[position];
          break;
        case block:
          matches &&= nameCount === 1;
          position++;
          break;
      }
    },
  });
  return found && matches && position === expected.length;
}

export function azureBlockWriter(
  path: string,
  { blockSize, retries }: BlockSettings,
  run: AzureUploadRequest,
  signal?: AbortSignal,
): StagedFileWriter {
  const upload = randomUUID();
  const ids: string[] = [];
  const pending = new UploadBuffer(blockSize);
  let size = 0n;
  let etag: string | undefined;
  let closed = false;
  let aborting: Promise<void> | undefined;

  const retryable = (error: unknown): boolean =>
    isRetryableUploadError(
      error,
      error instanceof AzureFileIOError ? error.status : undefined,
    );

  async function stage(bytes: Uint8Array): Promise<void> {
    if (ids.length === maxBlocks) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Azure Blob upload exceeds 50,000 blocks',
      );
    }
    const id = Buffer.from(
      upload + String(ids.length).padStart(5, '0'),
    ).toString('base64');
    for (let attempt = 0; ; attempt++) {
      signal?.throwIfAborted();
      try {
        await run((io) => io.stage(path, id, bytes, signal));
        break;
      } catch (error) {
        signal?.throwIfAborted();
        // Repeating an uncommitted block ID replaces only the same block with
        // the same bytes.
        if (attempt >= retries || !retryable(error)) {
          throw error;
        }
        await waitForUploadRetry(attempt, signal);
      }
    }
    ids.push(id);
    size += BigInt(bytes.length);
  }

  async function commit(): Promise<string> {
    try {
      return await run((io) => io.commit(path, ids, signal));
    } catch (error) {
      signal?.throwIfAborted();
      if (retries && retryable(error)) {
        const found = await run((io) =>
          io.confirm(path, ids, size, signal),
        ).catch(() => undefined);
        if (found) {
          return found;
        }
      }
      signal?.throwIfAborted();
      throw error;
    }
  }

  async function abort(): Promise<void> {
    closed = true;
    pending.take();
    // Azure expires uncommitted blocks. Deleting or committing an empty list
    // would affect the blob.
    if (etag) {
      const owned = etag;
      await run((io) => io.remove(path, owned));
    }
  }

  return {
    async append(bytes) {
      if (closed) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'Azure staged writer is closed',
        );
      }
      signal?.throwIfAborted();
      await pending.append(bytes, stage);
    },
    async finish() {
      if (closed) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'Azure staged writer is closed',
        );
      }
      closed = true;
      signal?.throwIfAborted();
      const tail = pending.take();
      if (ids.length) {
        if (tail.length) {
          await stage(tail);
        }
        signal?.throwIfAborted();
        etag = await commit();
      } else {
        etag = await run((io) => io.put(path, tail, signal));
      }
      signal?.throwIfAborted();
    },
    abort: () => (aborting ??= abort()),
  };
}
