import { IcebergError } from '../../errors.js';
import { checkedRangeFile, type FileIO } from './file-io.js';

/** A single file with exact, zero-based byte reads. */
export interface RangeSource {
  readonly size: number;
  readRange(
    offset: number, length: number, signal?: AbortSignal,
  ): Promise<Uint8Array>;
}

/** Bind a file location once and keep offsets exact at the FileIO boundary. */
export async function openRangeSource(
  io: Pick<FileIO, 'readRange' | 'size'>,
  location: string,
  options: { readonly size?: bigint; readonly signal?: AbortSignal } = {},
): Promise<RangeSource> {
  const { signal } = options;
  signal?.throwIfAborted();
  const read = io.readRange?.bind(io);
  if (!read) {
    throw new IcebergError('INVALID_ARGUMENT', 'FileIO requires readRange');
  }
  let size = options.size;
  if (size === undefined) {
    try {
      size = await io.size?.(location, signal);
    } finally {
      signal?.throwIfAborted();
    }
  }
  if (typeof size !== 'bigint' || size < 0n ||
      size > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Provide a file size in the safe integer range',
    );
  }
  const file = checkedRangeFile(location, Number(size),
    async (offset, count, active) => {
      try {
        return await read(location, BigInt(offset), count, size, active);
      } catch (error) {
        active?.throwIfAborted();
        throw error;
      }
    },
    signal,
  );
  return { size: file.size, readRange: file.read };
}
