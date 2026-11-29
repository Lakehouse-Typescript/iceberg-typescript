import { parquetMagic } from '../format.js';
import { IcebergError } from '../../errors.js';
import {
  combineReadSignals,
  withRangeReadSignal,
  yieldToIO,
  type BufferRangeFile,
} from '../../io/file-io.js';
import type { Schema } from '../../metadata/index.js';
import { rowIdField, sequenceField } from '../../metadata/columns.js';
import type { ParquetReadProjection } from '../../io/read-projection.js';
import { onFileRowCount, smallParquetRangeBytes }
  from '../../io/read-projection.js';
import { readAheadDemand } from '../../io/read-ahead-budget.js';
import { rowsFromBatches, type RowBatch } from '../../rows/batches.js';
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
} from './footer.js';
import type { ParquetFooterLayout } from './layout.js';
import type { CachedParquetRead } from './scan/projection-cache.js';
import type { ParquetMembership } from './pruning/types.js';
import { parquetRangeCache } from './ranges.js';
import { hasParquetPageLimits } from '../../io/read-limits.js';
import { localParquetScanCache } from './scan-cache.js';
import { parquetLeadingRange } from './leading-marker.js';
import { parquetFooterOpening } from './opening-range.js';

const flatParquetFileBytes = 256 * 1024;

let batchReader: Promise<typeof readParquetBatches> | undefined;
let readCapturedFlat:
  typeof import('./scan/captured-flat.js').readCapturedFlatParquet | undefined;
let findCachedIntegerBatches:
  typeof import('./scan/projection-cache.js').tryCachedIntegerBatches |
  undefined;

function loadBatchReader(reading = false): Promise<typeof readParquetBatches> {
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
  if (
    buffer.length < 12 ||
    buffer.subarray(0, 4).toString('ascii') !== parquetMagic
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet file header');
  }
  const length = parquetFooterLength(buffer, buffer.length);
  const footerOffset = buffer.length - length - 8;
  const { metadata, statistics } = parseParquetScanFooter(
    buffer.subarray(footerOffset, -8), options.parquetPruning !== undefined,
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
): AsyncGenerator<Record<string, unknown>, void, unknown> {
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

function readsWholeFile(
  metadata: FileMetaData,
  options: ParquetReadProjection,
): boolean {
  const prefix = options.parquetFilePrefix;
  return prefix !== undefined &&
    !options.parquetFilter && !options.parquetRange &&
    prefix >= Number(metadata.num_rows) && metadata.num_rows <= 262_144n;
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
  const batch = await readFlatCapture(
    bytes, file.entry.metadata, schema, projection, file.entry.start, active,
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

async function readFlatCapture(
  bytes: Uint8Array, metadata: FileMetaData, schema: Schema,
  projection: ParquetReadProjection, footerOffset: number,
  signal: AbortSignal | undefined,
): Promise<RowBatch | undefined> {
  signal?.throwIfAborted();
  const read = readCapturedFlat ??=
    (await import('./scan/captured-flat.js')).readCapturedFlatParquet;
  signal?.throwIfAborted();
  return read(bytes, metadata, schema, projection, footerOffset);
}

export function canReadSmallLocalParquet(
  schema: Schema,
  projection: ParquetReadProjection,
): boolean {
  return projection.parquetSerialDecode === true &&
    !projection.readLimits && !projection[readAheadDemand] &&
    !projection.parquetPruning && canReadFlatCapture(schema, projection);
}

function canDecodeReadAheadCapture(
  schema: Schema, projection: ParquetReadProjection,
): boolean {
  // Arrow can apply an integer range to the captured reader's single group.
  const filterDecodedIntegers = projection.parquetFilterDecodedIntegers &&
    schema.fields.every(({ type, required }) => type === 'int' && required);
  return !hasParquetPageLimits(projection.readLimits) &&
    canReadFlatCapture(schema, projection) &&
    (!projection.parquetPruning || filterDecodedIntegers === true);
}

function canReadFlatCapture(
  schema: Schema, projection: ParquetReadProjection,
): boolean {
  return !projection[onFileRowCount] &&
    !projection.nameMapping && !projection.resolveSchema &&
    !projection.validateStoredSchema && !projection.onFileLayout &&
    !projection.validateStoredFieldIds &&
    !projection.parquetFilter &&
    !projection.parquetRange && projection.parquetFilePrefix === undefined &&
    schema.fields.some(({ type }) => type === 'int' || type === 'string') &&
    schema.fields.every(({ id, type }) =>
      type === 'int' || type === 'string' ||
      (type === 'long' && (id === rowIdField.id || id === sequenceField.id)),
    );
}

export async function openParquetFileReader(
  ranges: BufferRangeFile,
  local?: LocalParquetFile,
  footerWindow?: number,
  bufferSmallGroups = false,
): Promise<ParquetFileReader> {
  const cachedFile = local && localParquetScanCache && {
    cache: localParquetScanCache,
    key: JSON.stringify([local.path, local.fingerprint]),
  };
  const cached = cachedFile?.cache.get(cachedFile.key);
  const readSmallFile = !cached && local?.readSmallFile &&
    ranges.size >= 12 && ranges.size <= flatParquetFileBytes;
  const preloading = readSmallFile ? undefined : loadBatchReader(true);
  const captured = readSmallFile
    ? await ranges.read(0, ranges.size)
    : undefined;
  const entry = cached?.kind === 'footer'
    ? cached.footer
    : await readParquetFooter(ranges, captured, footerWindow);
  if (cachedFile && !cached) {
    cachedFile.cache.rememberFooter(cachedFile.key, entry);
  }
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

async function openLeadingParquet(
  ranges: BufferRangeFile, window: number, signal?: AbortSignal,
) {
  const file = withRangeReadSignal(ranges, signal);
  const entry = await readParquetFooter(
    file, undefined, window, false, false,
  ).catch(
    async (error: unknown) => {
      signal?.throwIfAborted();
      checkParquetHeader(await file.read(0, 4));
      throw error;
    },
  );
  return { entry, leading: parquetLeadingRange(ranges, signal) };
}

type LeadingParquet = Awaited<ReturnType<typeof openLeadingParquet>>;

export async function openParquetPrefixRows(
  ranges: BufferRangeFile, schema: Schema, prefix: number,
): Promise<
  Record<string, unknown>[] | AsyncGenerator<RowBatch, void, unknown>
> {
  const opened = await openLeadingParquet(ranges, parquetPrefixFooterWindow);
  const { entry, leading } = opened;
  const { readFlatParquetPrefix } = await import('./scan/flat-prefix.js');
  const rows = await readFlatParquetPrefix(
    leading.file, entry.start, entry.metadata, schema, prefix, leading.signal,
    entry.suffixOffset, entry.suffix,
  );
  if (rows) {
    await leading.ensure();
    return rows;
  }
  return decodeOpenedLeadingParquet(
    opened, schema, { parquetFilePrefix: prefix }, true,
  );
}

async function* decodeOpenedLeadingParquet(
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
  if (demand?.decodeOnDemand && ranges.size <= smallParquetRangeBytes) {
    const bytes = await file.read(0, ranges.size);
    await demand.wait();
    yield* decodeParquetBatches(bytes, schema, options);
    return;
  }
  const { window, mergeLeading } = parquetFooterOpening(ranges.size, options);
  if (mergeLeading) {
    const opening = openLeadingParquet(
      ranges, window, options.parquetReadSignal,
    );
    if (
      ranges.size <= flatParquetFileBytes && schema.fields.length <= 4 &&
      canReadFlatCapture(schema, options) &&
      !hasParquetPageLimits(options.readLimits)
    ) {
      const [
        { entry, leading }, { readProjectedFlatParquet },
      ] = await Promise.all([
        opening, yieldToIO().then(() => import('./scan/captured-flat.js')),
      ]);
      const source = parquetRangeCache(
        leading.file, entry.suffixOffset, entry.suffix,
      );
      let batch: RowBatch | undefined;
      try {
        batch = await readProjectedFlatParquet(
          source, entry.metadata, schema, options, entry.start, leading.signal,
        );
      } catch (error) {
        await leading.ensure();
        throw error;
      }
      if (batch) {
        await leading.ensure();
        yield batch;
        return;
      }
      yield* decodeOpenedLeadingParquet(
        { entry, leading }, schema, options, bufferSmallGroups,
      );
      return;
    }
    const readBatches = loadBatchReader(true);
    yield* decodeOpenedLeadingParquet(
      await opening, schema, options, bufferSmallGroups, await readBatches,
    );
    return;
  }
  const read = await openParquetFileReader(
    file, undefined, window, bufferSmallGroups,
  );
  yield* read(schema, options, options.parquetReadSignal);
}
