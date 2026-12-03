import { IcebergError } from '../../../errors.js';
import { combineReadSignals } from '../../../io/files/file-io.js';
import { parquetNativeColumns } from '../../../metadata/name-mapping.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import type { ModularParquet } from '../../encryption.js';
import type { PageLocation, PageRanges } from '../../page-index.js';
import type {
  ColumnData as ParquetChunk,
  FileMetaData,
  RowGroup,
} from '../../types.js';
import {
  parquetRangeBuffer, trackedParquetBuffer, type ParquetBuffer,
} from './buffer.js';
import {
  planFlatIndexedParquetRead,
  planFlatParquetRead,
  planNestedParquetRead,
  readFlatIndexedParquetChunks,
  readFlatParquetChunks,
  readNestedParquetChunks,
} from '../file/chunks.js';
import type { ParquetReadLayout } from '../file/layout.js';
import { parquetPageLimits } from '../limits.js';
import {
  flattenParquetStructRead,
  validateParquetStructColumns,
  type ParquetStructColumns,
} from '../columns/structs.js';
import { parquetCompressors } from '../values/index.js';
import type { ParquetGroupRetention } from './group-retention.js';

interface ParquetChunkReadOptions {
  file: ParquetBuffer;
  metadata: FileMetaData;
  columns?: string[];
  pageRangesByGroup?: PageRanges[];
  pageLocationsByGroup?: Record<string, PageLocation[]>[];
  nativeUtf8?: boolean;
  nativeNested?: boolean;
  serialDecode?: true;
  signal?: AbortSignal;
  requestWorker?: () => void;
  readLimits?: ParquetReadProjection['readLimits'];
  retention?: ParquetGroupRetention | undefined;
  prefixRows?: number | undefined;
}

export async function readParquetChunks(
  options: ParquetChunkReadOptions,
  structs?: ParquetStructColumns,
) {
  const pageLimits = parquetPageLimits(options.readLimits);
  const chunks = new Map<string, ParquetChunk[]>();
  const { ranges } = options.file;
  const scope = ranges && {
    ranges,
    controller: new AbortController(),
    reads: new Set<Promise<ArrayBuffer | Uint8Array>>(),
  };
  const layout = structs
    ? flattenParquetStructRead(options.metadata, structs, options.columns)
    : options;
  const source = scope
    ? parquetRangeBuffer(scope.ranges, scope.controller.signal)
    : options.file;
  const { pageRangesByGroup, pageLocationsByGroup } = options;
  const indexed =
    pageRangesByGroup && pageLocationsByGroup
      ? planFlatIndexedParquetRead(
          layout.metadata,
          layout.columns,
          source.byteLength,
          pageRangesByGroup,
          pageLocationsByGroup,
        )
      : undefined;
  const flat = pageRangesByGroup
    ? undefined
    : planFlatParquetRead(layout.metadata, layout.columns, source.byteLength);
  const nested =
    !flat && !indexed
      ? planNestedParquetRead(
          layout.metadata,
          layout.columns,
          source.byteLength,
          pageRangesByGroup,
          pageLocationsByGroup,
        )
      : undefined;
  let failure: { error: unknown } | undefined;
  function cancel(error: unknown) {
    failure ??= { error };
    scope?.controller.abort(error);
  }
  const file = scope
    ? trackedParquetBuffer(source, scope.reads, cancel)
    : source;
  function onChunk(chunk: ParquetChunk): void {
    options.retention?.retain(chunk);
    const pages = chunks.get(chunk.columnName);
    if (pages) {
      pages.push(chunk);
    } else {
      chunks.set(chunk.columnName, [chunk]);
    }
  }
  try {
    if (indexed) {
      await readFlatIndexedParquetChunks(
        file, indexed, parquetCompressors, onChunk, pageLimits,
        options.retention, options.prefixRows,
      );
    } else if (flat) {
      await readFlatParquetChunks(file, flat, parquetCompressors, onChunk, {
        nativeUtf8: options.nativeUtf8 || options.nativeNested,
        serialDecode: options.serialDecode,
        signal: combineReadSignals(options.signal, scope?.controller.signal),
        requestWorker: options.requestWorker,
        pageLimits,
        retention: options.retention,
        prefixRows: options.prefixRows,
        prepareGzip: options.readLimits?.readAheadBufferBytes === undefined,
        inFlightReadBytes: options.readLimits?.inFlightReadBytes,
      });
    } else if (nested) {
      await readNestedParquetChunks(
        file,
        nested,
        parquetCompressors,
        onChunk,
        options.nativeNested,
        pageLimits,
        options.retention,
      );
    } else {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Unsupported Parquet column layout',
      );
    }
    if (failure) {
      throw failure.error;
    }
  } catch (error) {
    if (scope) {
      cancel(error);
      await Promise.allSettled(scope.reads);
    }
    throw failure ? failure.error : error;
  }
  return chunks;
}

export function coversParquetColumns(
  chunks: ReadonlyMap<string, ParquetChunk[]>,
  names: readonly string[],
  ranges: PageRanges,
  length: number,
): boolean {
  for (const name of names) {
    const pages = chunks.get(name);
    if (!pages) {
      return false;
    }
    if (pages.length > 1) {
      pages.sort((a, b) => a.rowStart - b.rowStart);
    }
    let previousEnd = 0;
    let range = 0;
    let next = ranges[0]?.[0] ?? length;
    for (const { rowStart, rowEnd } of pages) {
      if (rowStart < previousEnd || rowEnd <= rowStart || rowEnd > length) {
        return false;
      }
      previousEnd = rowEnd;
      if (range === ranges.length || rowEnd <= next) {
        continue;
      }
      if (rowStart > next) {
        return false;
      }
      let requested = ranges[range];
      while (requested && rowEnd >= requested[1]) {
        requested = ranges[++range];
        next = requested?.[0] ?? length;
      }
      next = Math.max(next, rowEnd);
    }
    if (range !== ranges.length) {
      return false;
    }
  }
  return true;
}

export async function readFullParquetChunks(
  file: ParquetBuffer,
  metadata: FileMetaData,
  length: number,
  names: string[],
  projection: ParquetReadProjection,
  columns?: string[],
  structs?: ParquetStructColumns,
  cached?: ReadonlyMap<string, ParquetChunk[]>,
  retention?: ParquetGroupRetention,
  prefixRows?: number,
): Promise<Map<string, ParquetChunk[]>> {
  const missing = cached && names.filter((name) => !cached.has(name));
  const selected = missing ?? columns;
  const nativeColumns = projection[parquetNativeColumns];
  const {
    parquetReadSignal: signal,
    requestParquetWorker: requestWorker,
    parquetSerialDecode: serialDecode,
  } = projection;
  const chunks = await readParquetChunks(
    {
      file,
      metadata,
      readLimits: projection.readLimits,
      retention,
      prefixRows,
      ...(selected && { columns: selected }),
      ...(signal && { signal }),
      ...(nativeColumns === 'utf8' && { nativeUtf8: true }),
      ...(nativeColumns === 'nested' && { nativeNested: true }),
      ...(requestWorker && { requestWorker }),
      ...(serialDecode && { serialDecode }),
    },
    structs,
  );
  const coverage: PageRanges = [[0, prefixRows ?? length]];
  if (!coversParquetColumns(chunks, missing ?? names, coverage, length)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected Parquet column row coverage',
    );
  }
  if (cached) {
    retention?.retain(cached);
    for (const [name, pages] of cached) {
      chunks.set(name, pages);
    }
  }
  if (structs) {
    validateParquetStructColumns(structs, chunks, prefixRows ?? length);
  }
  return chunks;
}

export async function readParquetGroupChunks(
  source: ParquetBuffer | ModularParquet,
  projection: ParquetReadProjection,
  layout: ParquetReadLayout,
  group: RowGroup,
  index: number,
  length: number,
  cached?: ReadonlyMap<string, ParquetChunk[]>,
  retention?: ParquetGroupRetention,
  prefixRows?: number,
): Promise<Map<string, ParquetChunk[]>> {
  const { file, rowGroup, close } = 'group' in source
    ? await source.group(
      group, index, layout.selected, retention, projection.parquetReadSignal,
    )
    : { file: source, rowGroup: group };
  try {
    return await readFullParquetChunks(
      file,
      { ...layout.physical, row_groups: [rowGroup], num_rows: group.num_rows },
      length,
      layout.flatNames,
      projection,
      layout.columns,
      layout.structs,
      cached,
      retention,
      prefixRows,
    );
  } finally {
    close?.();
  }
}
