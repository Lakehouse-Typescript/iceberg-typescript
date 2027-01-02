import {
  combineReadSignals,
  withRangeReadSignal,
  yieldToIO,
  type BufferRangeFile,
} from '../../io/files/file-io.js';
import type { Schema } from '../../metadata/index.js';
import type { ParquetReadProjection } from '../../io/read/projection.js';
import type { RowBatch } from '../../rows/batches.js';
import type {
  parquetBatches as readParquetBatches, ParquetFileReader,
} from './scan/batches.js';
import {
  capturedParquetBuffer,
  parquetBytesBuffer,
  parquetRangeBuffer,
} from './scan/buffer.js';
import { readParquetFooter } from './file/footer.js';
import type { ParquetFooterLayout } from './file/layout.js';
import type { CachedParquetRead } from './scan/projection-cache.js';
import type { ParquetMembership } from './pruning/types.js';
import { parquetRangeCache } from './file/ranges.js';
import { hasParquetPageLimits } from '../../io/read/limits.js';
import type { LeadingParquet } from './columns/leading.js';
import { readsWholeFile } from './plaintext-capture.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

export const flatParquetFileBytes = 256 * bytesPerKibibyte;

let batchReader: Promise<typeof readParquetBatches> | undefined;

let findCachedIntegerBatches:
  typeof import('./scan/projection-cache.js').tryCachedIntegerBatches |
  undefined;

export async function prepareProjectionCache(): Promise<void> {
  if (!findCachedIntegerBatches) {
    const cache = await import('./scan/projection-cache.js');
    findCachedIntegerBatches = cache.tryCachedIntegerBatches;
  }
}

export function loadBatchReader(
  reading = false,
): Promise<typeof readParquetBatches> {
  if (!batchReader) {
    const load = () => import('./scan/batches.js');
    const module = reading ? yieldToIO().then(load) : load();
    batchReader = module.then(({ parquetBatches }) =>
      parquetBatches,
    );
    // The decoder can finish loading while the footer read is still pending.
    void batchReader.catch(() => {});
  }
  return batchReader;
}

function valueDictionaryCache(
  cachedFile: CachedParquetRead,
): ParquetMembership['valueDictionaries'] {
  return {
    get(type, group, column) {
      const entry = cachedFile.cache.get(
        `${cachedFile.key}:dictionary:${type}:${group}:${column}`,
      );
      return entry?.kind === 'valueDictionary' ? entry.values : undefined;
    },
    remember(type, group, column, values) {
      cachedFile.cache.rememberValueDictionary(
        `${cachedFile.key}:dictionary:${type}:${group}:${column}`,
        values,
      );
    },
  };
}

export interface OpenPlaintextReader {
  readBatches: typeof readParquetBatches;
  ranges: BufferRangeFile;
  entry: Awaited<ReturnType<typeof readParquetFooter>>;
  captured: Buffer | undefined;
  cachedFile: CachedParquetRead | undefined;
  cacheGroups: CachedParquetRead | undefined;
  footerLayout: ParquetFooterLayout | undefined;
  bufferSmallGroups: boolean;
}

export function createPlaintextReader({
  ranges, entry, captured, cachedFile, cacheGroups, footerLayout,
  bufferSmallGroups, readBatches,
}: OpenPlaintextReader): ParquetFileReader {
  const { suffixOffset, suffix, start, metadata, statistics } = entry;
  return (schema, options = {}, signal) => {
    const cachedGroups = hasParquetPageLimits(options.readLimits) ||
      options.readLimits?.readAheadBufferBytes !== undefined
      ? undefined
      : cacheGroups;
    if (cachedGroups && footerLayout && findCachedIntegerBatches) {
      const batches = findCachedIntegerBatches(
        schema, options, footerLayout, cachedGroups.cache, signal,
      );
      if (batches) {
        return batches;
      }
    }
    const pruning = options.parquetPruning;
    const needsMembership = pruning?.bloomFieldIds?.size;
    const batchOptions = {
      streamRowGroups: true,
      bufferSmallGroups,
      footerOffset: start,
      cachedFile: cachedGroups,
      statistics: pruning ? statistics : undefined,
    };
    if (captured && !needsMembership) {
      const active = combineReadSignals(signal, options.parquetReadSignal);
      return readBatches(
        () =>
          capturedParquetBuffer(captured, active, options.parquetSerialDecode),
        metadata, schema, options, batchOptions,
      );
    }
    if (suffixOffset === 0 && !pruning) {
      // The footer read already fetched the entire file.
      const file = parquetBytesBuffer(suffix, signal);
      batchOptions.streamRowGroups = !readsWholeFile(metadata, options);
      return readBatches(file, metadata, schema, options, batchOptions);
    }
    const source = parquetRangeCache(
      withRangeReadSignal(ranges, signal), suffixOffset, suffix,
    );
    const file = parquetRangeBuffer(source);
    if (!needsMembership) {
      return readBatches(file, metadata, schema, options, batchOptions);
    }
    return (async function* () {
      const { plaintextParquetMembership } =
        await import('./pruning/membership.js');
      const membership = plaintextParquetMembership(
        source,
        start,
        source.rememberDictionary,
        cachedFile && valueDictionaryCache(cachedFile),
      );
      yield* readBatches(
        file, metadata, schema, options, { ...batchOptions, membership },
      );
    })();
  };
}

export async function* decodeOpenedLeadingParquet(
  { leading, entry }: LeadingParquet,
  schema: Schema,
  options: ParquetReadProjection,
  bufferSmallGroups: boolean,
  reader?: typeof readParquetBatches,
): AsyncGenerator<RowBatch, void, unknown> {
  const read = createPlaintextReader({
    readBatches: reader ?? await loadBatchReader(),
    ranges: leading.file,
    entry,
    captured: undefined,
    cachedFile: undefined,
    cacheGroups: undefined,
    footerLayout: undefined,
    bufferSmallGroups,
  });
  let checked = false;
  try {
    for await (const batch of read(schema, {
      ...options, parquetReadSignal: leading.signal,
    })) {
      if (!checked) {
        await leading.ensure();
        checked = true;
      }
      yield batch;
    }
  } catch (error) {
    if (!checked) {
      await leading.ensure();
    }
    throw error;
  }
  if (!checked) {
    await leading.ensure();
  }
}
