import { combineReadSignals } from '../../../io/files/file-io.js';
import type { BufferRangeFile } from '../../../io/files/file-io.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { smallParquetRangeBytes } from '../../../io/read/projection.js';

export const parquetFooterReadBytes = 4096;

export function parquetFooterOpening(
  size: number, options: ParquetReadProjection,
): { window: number; mergeLeading: boolean } {
  const requested = options.parquetFooterWindow ??
    (options.parquetFilePrefix === undefined
      ? undefined : smallParquetRangeBytes);
  const window = requested ?? parquetFooterReadBytes;
  const mergeLeading =
    (options.parquetMergeLeadingRange === true ||
      (requested !== undefined && !options.readLimits)) &&
    size > window && !options.parquetFilter && !options.parquetPruning &&
    !options.parquetRange && !options.onFileLayout && !options.resolveSchema &&
    !options.validateStoredSchema && !options.validateStoredFieldIds;
  return { window, mergeLeading };
}

export function prefetchParquetOpening(
  range: BufferRangeFile, length: number, parent?: AbortSignal,
): { file: BufferRangeFile; close(): Promise<void> } {
  const start = range.size - length;
  const controller = new AbortController();
  const signal = combineReadSignals(parent, controller.signal);
  const bytes = range.read(start, length, signal).then(
    (value) => ({ value }), (error: unknown) => ({ error }),
  );
  let first = true;
  return {
    file: {
      size: range.size,
      async read(offset, size, active) {
        if (first && offset === start && size === length) {
          first = false;
          active?.throwIfAborted();
          const result = await bytes;
          active?.throwIfAborted();
          if ('error' in result) {
            throw result.error;
          }
          return result.value;
        }
        return range.read(offset, size, active);
      },
    },
    async close() {
      controller.abort();
      await bytes;
    },
  };
}
