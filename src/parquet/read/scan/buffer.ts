import { IcebergError } from '../../../errors.js';
import type { BufferRangeFile } from '../../../io/files/file-io.js';
import type { AsyncBuffer } from '../../types.js';
import { isOwnedLeadingView } from '../pages/leading-marker.js';

export type ParquetBuffer = AsyncBuffer & { ranges?: BufferRangeFile };

export function parquetRangeBuffer(
  ranges: BufferRangeFile,
  signal?: AbortSignal,
): ParquetBuffer {
  return {
    ranges,
    byteLength: ranges.size,
    async readOwned(start, end) {
      const bytes = await ranges.read(start, end - start, signal);
      if (isOwnedLeadingView(bytes)) {
        return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      }
      return new Uint8Array(ownedArrayBuffer(bytes));
    },
    async slice(start, end = ranges.size) {
      return ownedArrayBuffer(await ranges.read(start, end - start, signal));
    },
  };
}

function ownedArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  const { buffer, byteOffset, byteLength } = bytes;
  if (buffer instanceof ArrayBuffer) {
    if (byteOffset === 0 && byteLength === buffer.byteLength) {
      return buffer;
    }
    if (buffer.constructor === ArrayBuffer) {
      return ArrayBuffer.prototype.slice.call(
        buffer, byteOffset, byteOffset + byteLength,
      );
    }
  }
  const output = new Uint8Array(bytes.length);
  output.set(bytes);
  return output.buffer;
}

export function trackedParquetBuffer(
  source: AsyncBuffer,
  reads: Set<Promise<ArrayBuffer | Uint8Array>>,
  cancel: (error: unknown) => void,
): AsyncBuffer {
  function track<Bytes extends ArrayBuffer | Uint8Array>(
    input: Bytes | Promise<Bytes>,
  ): Promise<Bytes> {
    const read = Promise.resolve(input).catch((error: unknown) => {
      cancel(error);
      throw error;
    });
    reads.add(read);
    // A sibling decoder may fail before it awaits this range.
    const settled = () => { reads.delete(read); };
    void read.then(settled, settled);
    return read;
  }
  const readOwned = source.readOwned;
  return {
    byteLength: source.byteLength,
    slice(start, end) {
      return track(source.slice(start, end));
    },
    ...(readOwned && {
      readOwned(start: number, end: number) {
        return track(readOwned.call(source, start, end));
      },
    }),
  };
}

export function parquetBytesBuffer(
  bytes: Uint8Array,
  signal?: AbortSignal,
): ParquetBuffer {
  return {
    byteLength: bytes.byteLength,
    view(start, end) {
      signal?.throwIfAborted();
      return bytes.subarray(start, end);
    },
    slice(start, end) {
      signal?.throwIfAborted();
      return ownedArrayBuffer(bytes.subarray(start, end));
    },
  };
}

export function capturedParquetBuffer(
  bytes: Buffer,
  signal?: AbortSignal,
  inlineSmallIntegerRuns?: true,
): ParquetBuffer {
  return {
    byteLength: bytes.byteLength,
    ...(inlineSmallIntegerRuns && { inlineSmallIntegerRuns }),
    slice(start, end = bytes.byteLength) {
      signal?.throwIfAborted();
      if (
        !Number.isSafeInteger(start) ||
        !Number.isSafeInteger(end) ||
        start < 0 ||
        end < start ||
        end > bytes.byteLength
      ) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet byte range');
      }
      // Decoders can retain their ranges. Keep the verified capture private.
      return Uint8Array.from(bytes.subarray(start, end)).buffer;
    },
  };
}
