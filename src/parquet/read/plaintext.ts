import { IcebergError } from '../../errors.js';
import {
  combineReadSignals,
  withRangeReadSignal,
  yieldToIO,
  type BufferRangeFile,
} from '../../io/files/file-io.js';
import type { Schema } from '../../metadata/index.js';
import type { ParquetReadProjection } from '../../io/read/projection.js';
import { smallParquetRangeBytes } from '../../io/read/projection.js';
import {
  readAheadBufferBudget, readAheadDemand,
} from '../../io/read/ahead-budget.js';
import { rowsFromBatches, type RowBatch } from '../../rows/batches.js';
import type { Row, RowStream } from '../../rows/index.js';
import type { FileMetaData } from '../types.js';
import type {
  parquetBatches as readParquetBatches, ParquetFileReader,
} from './scan/batches.js';
import {
  capturedParquetBuffer,
  parquetBytesBuffer,
  parquetRangeBuffer,
} from './scan/buffer.js';
import {
  checkParquetHeader,
  parquetFooterLength,
  parseParquetScanFooter,
  readParquetFooter,
} from './file/footer.js';
import type { ParquetFooter } from './file/footer.js';
import type { ParquetFooterLayout } from './file/layout.js';
import type { CachedParquetRead } from './scan/projection-cache.js';
import type { ParquetMembership } from './pruning/types.js';
import { parquetRangeCache } from './file/ranges.js';
import {
  checkReadLimit, hasParquetPageLimits, parquetFooterLimit,
} from '../../io/read/limits.js';
import { localParquetScanCache } from './scan-cache.js';
import { openLeadingParquet } from './columns/leading.js';
import type { LeadingParquet } from './columns/leading.js';
import { decodeMergedLeadingParquet } from './columns/leading-batches.js';
import { parquetFooterOpening } from './file/opening-range.js';
import {
  canDecodeReadAheadCapture,
  canReadFlatCapture,
  canReadFlatCaptureLayout,
  readsWholeFile,
} from './plaintext-capture.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

export { canReadSmallLocalParquet } from './plaintext-capture.js';

export const flatParquetFileBytes = 256 * bytesPerKibibyte;
const localFlatCaptureBytes = 1024 * bytesPerKibibyte;

let batchReader: Promise<typeof readParquetBatches> | undefined;
let readCapturedFlat:
  typeof import('./scan/captured-flat.js').readCapturedFlatParquet | undefined;
let findCachedIntegerBatches:
  typeof import('./scan/projection-cache.js').tryCachedIntegerBatches |
  undefined;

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

export async function* decodeParquetBatches(
  bytes: Uint8Array,
  schema: Schema,
  options: ParquetReadProjection = {},
): AsyncGenerator<RowBatch, void, unknown> {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (buffer.length < 12) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet file header');
  }
  checkParquetHeader(buffer);
  const footerLimit = parquetFooterLimit(
    options.readLimits?.parquetFooterBytes,
  );
  const boundedLength = parquetFooterLength(
    buffer, buffer.length, footerLimit,
  );
  const footerOffset = buffer.length - boundedLength - 8;
  const { metadata, statistics } = parseParquetScanFooter(
    buffer.subarray(footerOffset, -8),
    options.parquetPruning !== undefined,
    footerLimit,
  );
  const demand = options[readAheadDemand];
  if (
    demand?.decodeOnDemand && demand.needed &&
    bytes.byteLength <= smallParquetRangeBytes &&
    canDecodeReadAheadCapture(schema, options)
  ) {
    const batch = await readFlatCapture(
      bytes, metadata, schema, options, footerOffset, options.parquetReadSignal,
    );
    if (batch) {
      yield batch;
      return;
    }
  }
  if (Object.getPrototypeOf(options) === Object.prototype &&
    Reflect.ownKeys(options).length === 0) {
    const { readSmallFlatParquet } = await import('./scan/small-file.js');
    const small = readSmallFlatParquet(bytes, metadata, schema);
    if (small) {
      yield small;
      return;
    }
  }
  const file = parquetBytesBuffer(bytes);
  let membership: ParquetMembership | undefined;
  const pruning = options.parquetPruning;
  if (pruning?.bloomFieldIds?.size) {
    const { plaintextParquetMembership } =
      await import('./pruning/membership.js');
    membership = plaintextParquetMembership(
      {
        size: buffer.length,
        async read(offset, length) {
          return buffer.subarray(offset, offset + length);
        },
      },
      footerOffset,
    );
  }
  const read = await loadBatchReader();
  yield* read(
    file,
    metadata,
    schema,
    options,
    {
      streamRowGroups: pruning !== undefined,
      statistics: pruning ? statistics : undefined,
      membership,
      footerOffset,
    },
  );
}

export function decodeParquetRows(
  bytes: Uint8Array,
  schema: Schema,
  options: ParquetReadProjection = {},
): RowStream<Row, void> {
  return rowsFromBatches(decodeParquetBatches(bytes, schema, options));
}

interface LocalParquetFile {
  path: string;
  fingerprint: string;
  readSmallFile?: true;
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

interface OpenPlaintextReader {
  readBatches: typeof readParquetBatches;
  ranges: BufferRangeFile;
  entry: Awaited<ReturnType<typeof readParquetFooter>>;
  captured: Buffer | undefined;
  cachedFile: CachedParquetRead | undefined;
  cacheGroups: CachedParquetRead | undefined;
  footerLayout: ParquetFooterLayout | undefined;
  bufferSmallGroups: boolean;
}

function createPlaintextReader({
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

async function* readCapturedParquet(
  file: Omit<OpenPlaintextReader, 'readBatches'>,
  bytes: Buffer,
  schema: Schema,
  projection: ParquetReadProjection = {},
  signal?: AbortSignal,
): AsyncGenerator<RowBatch, void, unknown> {
  const active = combineReadSignals(signal, projection.parquetReadSignal);
  const { metadata, start } = file.entry;
  const pruning = projection.parquetPruning;
  const indexed = pruning && (pruning.bloomFieldIds?.size ||
    metadata.row_groups.some(({ columns }) =>
      columns.some(({ column_index_offset: columnIndexOffset }) =>
        columnIndexOffset !== undefined),
    ));
  const batch = indexed ? undefined : await readFlatCapture(
    bytes, metadata, schema, projection, start, active,
  );
  if (batch) {
    yield batch;
    return;
  }
  const readBatches = await loadBatchReader();
  yield* createPlaintextReader({ ...file, readBatches })(
    schema, projection, signal,
  );
}

export async function readFlatCapture(
  bytes: Uint8Array, metadata: FileMetaData, schema: Schema,
  projection: ParquetReadProjection, footerOffset: number,
  signal: AbortSignal | undefined,
): Promise<RowBatch | undefined> {
  signal?.throwIfAborted();
  if (!canReadFlatCaptureLayout(metadata)) {
    return;
  }
  const read = readCapturedFlat ??=
    (await import('./scan/captured-flat.js')).readCapturedFlatParquet;
  signal?.throwIfAborted();
  return read(bytes, metadata, schema, projection, footerOffset);
}

async function resolveParquetFooter(
  ranges: BufferRangeFile,
  cachedFile: CachedParquetRead | undefined,
  cachedFooter: ParquetFooter | undefined,
  captured: Buffer | undefined,
  footerWindow: number | undefined,
  footerLimit: number,
  includePruning: boolean,
): Promise<ParquetFooter> {
  if (
    cachedFooter && (!includePruning || cachedFooter.includePruning)
  ) {
    checkReadLimit(
      ranges.size - cachedFooter.start - 8, footerLimit, 'Parquet footer',
      'bytes', 'parquetFooterBytes',
    );
    return cachedFooter;
  }
  const entry = await readParquetFooter(
    ranges, captured, footerWindow, true, includePruning, footerLimit,
  );
  if (cachedFile) {
    cachedFile.cache.rememberFooter(
      cachedFile.key,
      entry,
      cachedFooter !== undefined,
    );
  }
  return entry;
}

export async function openParquetFileReader(
  ranges: BufferRangeFile,
  local?: LocalParquetFile,
  footerWindow?: number,
  bufferSmallGroups = false,
  maxFooterBytes?: number,
  includePruning = true,
): Promise<ParquetFileReader> {
  const footerLimit = parquetFooterLimit(maxFooterBytes);
  const cachedFile = local && localParquetScanCache && {
    cache: localParquetScanCache,
    key: JSON.stringify([local.path, local.fingerprint]),
  };
  const cached = cachedFile?.cache.get(cachedFile.key);
  const cachedFooter = cached?.kind === 'footer' ? cached.footer : undefined;
  const readSmallFile = !cached && local?.readSmallFile &&
    ranges.size >= 12 && ranges.size <= localFlatCaptureBytes;
  const preloading = readSmallFile ? undefined : loadBatchReader(true);
  const captured = readSmallFile
    ? await ranges.read(0, ranges.size)
    : undefined;
  const entry = await resolveParquetFooter(
    ranges,
    cachedFile,
    cachedFooter,
    captured,
    footerWindow,
    footerLimit,
    includePruning,
  );
  const file = {
    ranges,
    entry,
    captured,
    cachedFile,
    // Only keep decoded pages once a file is read again.
    cacheGroups: cached ? cachedFile : undefined,
    footerLayout: cached?.kind === 'footer' ? cached.footerLayout : undefined,
    bufferSmallGroups,
  };
  if (readSmallFile && captured) {
    return (schema, projection, signal) =>
      readCapturedParquet(file, captured, schema, projection, signal);
  }
  const readBatches = await (preloading ?? loadBatchReader());
  if (file.footerLayout && !findCachedIntegerBatches) {
    const cache = await import('./scan/projection-cache.js');
    findCachedIntegerBatches = cache.tryCachedIntegerBatches;
  }
  return createPlaintextReader({ ...file, readBatches });
}

export const parquetPrefixFooterWindow = smallParquetRangeBytes;

export async function openParquetPrefixRows(
  ranges: BufferRangeFile,
  schema: Schema,
  prefix: number,
  projection: Pick<ParquetReadProjection, 'nameMapping'> = {},
): Promise<
  Row[] | AsyncGenerator<RowBatch, void, unknown>
> {
  const opened = await openLeadingParquet(ranges, parquetPrefixFooterWindow);
  const { entry, leading } = opened;
  const { readFlatParquetPrefix } = await import('./scan/flat-prefix.js');
  const rows = await readFlatParquetPrefix(
    leading.file, entry.start, entry.metadata, schema, prefix, leading.signal,
    entry.suffixOffset, entry.suffix, projection.nameMapping,
  );
  if (rows) {
    await leading.ensure();
    return rows;
  }
  return decodeOpenedLeadingParquet(
    opened, schema, { ...projection, parquetFilePrefix: prefix }, true,
  );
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

export async function* decodeParquetFileBatches(
  ranges: BufferRangeFile,
  schema: Schema,
  options: ParquetReadProjection = {},
  bufferSmallGroups = false,
): AsyncGenerator<RowBatch, void, unknown> {
  options.parquetReadSignal?.throwIfAborted();
  const demand = options[readAheadDemand];
  const file = withRangeReadSignal(ranges, options.parquetReadSignal);
  const limits = options.readLimits;
  const flatCaptureLimits = !limits ||
    Object.keys(limits).every((key) => key === 'readAheadBufferBytes');
  if (
    ranges.size <= flatParquetFileBytes &&
    schema.fields.length >= 3 &&
    flatCaptureLimits && !options.parquetPruning &&
    !demand?.decodeOnDemand &&
    canReadFlatCapture(schema, options)
  ) {
    const budget = options[readAheadBufferBudget];
    const release = budget?.tryReserve(ranges.size);
    if (budget ? release : !limits?.readAheadBufferBytes) {
      try {
        const captured = await file.read(0, ranges.size);
        const entry = await readParquetFooter(
          file, captured, undefined, true,
          options.parquetPruning !== undefined,
        );
        await demand?.wait();
        const batch = await readFlatCapture(
          captured, entry.metadata, schema, options, entry.start,
          options.parquetReadSignal,
        );
        if (batch) {
          yield batch;
          return;
        }
        yield* decodeParquetBatches(captured, schema, options);
        return;
      } finally {
        release?.();
      }
    }
  }
  if (demand?.decodeOnDemand && ranges.size <= smallParquetRangeBytes) {
    const bytes = await file.read(0, ranges.size);
    await demand.wait();
    yield* decodeParquetBatches(bytes, schema, options);
    return;
  }
  const { window, mergeLeading } = parquetFooterOpening(ranges.size, options);
  if (mergeLeading) {
    yield* decodeMergedLeadingParquet(
      ranges,
      schema,
      options,
      bufferSmallGroups,
      window,
    );
    return;
  }
  const read = await openParquetFileReader(
    file, undefined, window, bufferSmallGroups,
    options.readLimits?.parquetFooterBytes,
    options.parquetPruning !== undefined,
  );
  yield* read(schema, options, options.parquetReadSignal);
}
