import type { BufferRangeFile } from '../../../io/files/file-io.js';
import { withRangeReadSignal } from '../../../io/files/file-io.js';
import { checkParquetHeader } from '../file/footer.js';

const ownedLeadingBytes = new WeakSet<Uint8Array>();

export function isOwnedLeadingView(bytes: Uint8Array): boolean {
  return ownedLeadingBytes.has(bytes);
}

export function parquetLeadingRange(
  ranges: BufferRangeFile, parent: AbortSignal | undefined,
): {
  file: BufferRangeFile;
  signal: AbortSignal;
  ensure(): void | Promise<void>;
} {
  const controller = new AbortController();
  const signal = parent
    ? AbortSignal.any([parent, controller.signal])
    : controller.signal;
  const source = withRangeReadSignal(ranges, signal);
  let checked = false;
  let merged = false;
  let queued = false;
  let probe: Promise<void> | undefined;

  function validate(bytes: Buffer): void {
    try {
      checkParquetHeader(bytes);
      checked = true;
    } catch (error) {
      controller.abort(error);
      throw error;
    }
  }

  function ensure(): void | Promise<void> {
    return checked ? undefined : (probe ??= source.read(0, 4).then(validate));
  }

  function probeAfterSiblings(): void {
    if (queued || merged || checked) {
      return;
    }
    queued = true;
    // Contiguous column reads start in the same turn as projected reads.
    queueMicrotask(() => {
      if (!merged) {
        void ensure()?.catch(() => {});
      }
    });
  }

  async function readLeading(
    length: number, requestSignal: AbortSignal | undefined,
  ): Promise<Buffer> {
    let bytes: Buffer | undefined;
    try {
      bytes = await source.read(0, length + 4, requestSignal);
    } catch {
      requestSignal?.throwIfAborted();
      signal.throwIfAborted();
    }
    if (bytes?.length === length + 4) {
      validate(bytes);
      const body = bytes.subarray(4);
      if (
        bytes.byteOffset === 0 &&
        bytes.byteLength === bytes.buffer.byteLength &&
        bytes.buffer instanceof ArrayBuffer
      ) {
        ownedLeadingBytes.add(body);
      }
      return body;
    }
    await ensure();
    return source.read(4, length, requestSignal);
  }

  return {
    file: {
      size: ranges.size,
      read(offset, length, requestSignal) {
        if (offset === 4 && length > 0 && !checked && !probe && !merged) {
          merged = true;
          return readLeading(length, requestSignal);
        }
        probeAfterSiblings();
        return source.read(offset, length, requestSignal);
      },
    },
    signal,
    ensure,
  };
}
