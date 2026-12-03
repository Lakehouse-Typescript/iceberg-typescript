import {
  positionDeletePathField, positionDeletePositionField, positionDeleteRow,
}
  from '../../metadata/schema/columns.js';
import type { Schema, Field } from '../../metadata/index.js';
import { LocalReadCache } from '../../io/local/read-cache.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { RowBatch } from '../../rows/batches.js';
import { IcebergError } from '../../errors.js';
import {
  legacyAbsoluteMetadataPath,
  bareLegacyMetadataPath,
} from '../../metadata/location.js';
import type { FileIO, ScanRangeFile } from '../../io/files/file-io.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import type { OrcKeyOptions } from '../../orc/read/encryption.js';
import type { ReadProjection } from '../../io/read/projection.js';
import { bindPredicate } from '../../predicate/index.js';
import { scanRangeOpeners } from '../../io/files/file-io.js';
import { readRowBatches } from '../../io/read/data-file.js';
import { sameFileKeyMetadata } from '../../encryption/index.js';
import { checkReadLimit, hasParquetPageLimits } from '../../io/read/limits.js';
import { verifiedPositionCounts } from './masks.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export const positionSchema: Schema = {
  'schema-id': 0,
  type: 'struct',
  fields: [
    { ...positionDeletePathField },
    { ...positionDeletePositionField },
  ],
};
export const POSITION_DELETE_ROW_ID = positionDeleteRow.id;

export function positionDeleteSchema(fields: Field[] | undefined): Schema {
  return fields
    ? {
        ...positionSchema,
        fields: [
          ...positionSchema.fields,
          {
            ...positionDeleteRow,
            type: { type: 'struct', fields },
          },
        ],
      }
    : positionSchema;
}

export type PositionDeleteRows = Map<string, Set<bigint>>;
export const positionDeleteCacheEntries = 65_536;

interface PositionReadOptions {
  signal?: AbortSignal | undefined;
  targets?: ReadonlySet<string> | undefined;
  readLimits?: ReadProjection['readLimits'];
}

const cachedPositionDeletes = new LocalReadCache<PositionDeleteRows>(
  4 * bytesPerMebibyte,
  (rows) => {
    let bytes = 256;
    for (const [path, positions] of rows) {
      bytes += 192 + path.length * 2 + positions.size * 64;
    }
    return bytes;
  },
);

type PositionEntry = readonly [path: string, position: bigint];

function positionEntry(
  file: ContentFileDescriptor,
  path: unknown,
  position: unknown,
): PositionEntry {
  if (typeof path !== 'string' || typeof position !== 'bigint') {
    throw new IcebergError(
      'CORRUPT_DATA', `Invalid delete row in ${file.path}`,
    );
  }
  if (position < 0n) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid negative delete position in ${file.path}`,
    );
  }
  return [path, position];
}

function* positionEntries(
  file: ContentFileDescriptor,
  batch: RowBatch,
  paths: unknown[],
  ordinals: unknown[],
): Generator<PositionEntry, void, unknown> {
  const columns = batch.readColumns?.();
  if (!columns) {
    for (const row of batch) {
      yield positionEntry(file, row.file_path, row.pos);
    }
    return;
  }
  const columnsOut = [paths, ordinals];
  for (let remaining = columns.rowCount; remaining > 0;) {
    const count = Math.min(remaining, 4096);
    columns.appendTo(columnsOut, count);
    for (let row = 0; row < count; row++) {
      yield positionEntry(file, paths[row], ordinals[row]);
    }
    paths.length = ordinals.length = 0;
    remaining -= count;
  }
}

async function collectPositionDeletes(
  file: ContentFileDescriptor,
  batches: AsyncIterable<RowBatch, unknown, unknown>,
  targets: ReadonlySet<string> | undefined,
  limit: number,
): Promise<PositionDeleteRows> {
  const deleted: PositionDeleteRows = new Map();
  const paths: unknown[] = [];
  const ordinals: unknown[] = [];
  let total = 0;
  let previousPath: string | undefined;
  let positions: Set<bigint> | undefined;
  for await (const batch of batches) {
    const entries = positionEntries(file, batch, paths, ordinals);
    for (const [stored, position] of entries) {
      const path = file.legacyAbsolutePaths
        ? legacyAbsoluteMetadataPath(
          stored, file.legacyAbsolutePaths === true
            ? undefined
            : file.legacyAbsolutePaths,
        )
        : stored;
      if (targets && !targets.has(path)) {
        continue;
      }
      if (path !== previousPath || !positions) {
        positions = deleted.get(path);
        if (!positions) {
          positions = new Set();
          deleted.set(path, positions);
        }
        previousPath = path;
      }
      const before = positions.size;
      positions.add(position);
      total += positions.size - before;
      checkReadLimit(total, limit, 'Position delete index', 'positions');
    }
  }
  return deleted;
}

async function readCachedPositions(
  file: ContentFileDescriptor,
  ranges: ScanRangeFile,
  projection: ReadProjection,
  signal: AbortSignal | undefined,
  targets: ReadonlySet<string> | undefined,
  limit: number,
): Promise<PositionDeleteRows> {
  const { fingerprint } = ranges;
  // Selective reads must never populate the entry for the whole file.
  const full =
    fingerprint === undefined ||
    hasParquetPageLimits(projection.readLimits)
      ? undefined
      : JSON.stringify([
          file.path, fingerprint, file.legacyAbsolutePaths, limit,
        ]);
  const key =
    targets && full ? JSON.stringify([full, [...targets].sort()]) : full;
  const cached =
    key === undefined
      ? undefined
      : (cachedPositionDeletes.get(key) ??
        (full !== undefined && targets
          ? cachedPositionDeletes.get(full)
          : undefined));
  let rows: PositionDeleteRows;
  try {
    if (cached) {
      rows = cached;
    } else {
      const { decodeParquetFileBatches } =
        await import('../../parquet/read/plaintext.js');
      rows = await collectPositionDeletes(
        file,
        decodeParquetFileBatches(ranges, positionSchema, projection),
        targets,
        limit,
      );
    }
  } finally {
    await ranges.close();
  }
  signal?.throwIfAborted();
  if (!cached && key !== undefined) {
    cachedPositionDeletes.set(key, rows);
    for (const positions of rows.values()) {
      verifiedPositionCounts.set(positions, null);
    }
  }
  return rows;
}

function positionProjection(
  file: ContentFileDescriptor,
  orc: OrcKeyOptions | undefined,
  { targets, readLimits, signal }: PositionReadOptions,
): ReadProjection {
  const projection: ReadProjection = orc?.keyProvider
    ? { orc: { keyProvider: orc.keyProvider } }
    : {};
  if (readLimits) {
    projection.readLimits = readLimits;
  }
  if (signal && file.format === 'PARQUET') {
    projection.parquetReadSignal = signal;
  }
  if (file.format === 'PARQUET' && targets?.size) {
    const values = [...targets];
    if (file.legacyAbsolutePaths) {
      for (const target of targets) {
        const bare = bareLegacyMetadataPath(target, file.legacyAbsolutePaths);
        if (bare !== undefined && !targets.has(bare)) {
          values.push(bare);
        }
      }
    }
    const predicate = bindPredicate(
      positionSchema,
      values.length === 1
        ? { op: 'eq', column: 'file_path', value: values[0] }
        : { op: 'in', column: 'file_path', values },
    );
    projection.parquetPruning = {
      fieldIds: predicate.fieldIds,
      bloomFieldIds: new Set(predicate.bloomFields?.() ?? []),
      mightMatch: predicate.mightMatch,
      onSkip() {},
    };
  }
  return projection;
}

export async function* readPositionDeleteBatches(
  io: FileIO,
  file: ContentFileDescriptor,
  encryption?: EncryptionOptions,
  orc?: OrcKeyOptions,
  options: PositionReadOptions = {},
): AsyncGenerator<Generator<PositionEntry, void, unknown>, void, unknown> {
  const paths: unknown[] = [];
  const ordinals: unknown[] = [];
  const projection = positionProjection(file, orc, options);
  for await (const batch of readRowBatches(
    io, file, positionSchema, projection, encryption,
  )) {
    options.signal?.throwIfAborted();
    yield positionEntries(file, batch, paths, ordinals);
  }
}

export async function* readPositionDeleteEntries(
  io: FileIO,
  file: ContentFileDescriptor,
  encryption?: EncryptionOptions,
  orc?: OrcKeyOptions,
  options: PositionReadOptions = {},
): AsyncGenerator<PositionEntry, void, unknown> {
  const { targets, signal } = options;
  for await (const batch of readPositionDeleteBatches(
    io, file, encryption, orc, options,
  )) {
    for (const [stored, position] of batch) {
      signal?.throwIfAborted();
      const path = file.legacyAbsolutePaths
        ? legacyAbsoluteMetadataPath(
          stored, file.legacyAbsolutePaths === true
            ? undefined
            : file.legacyAbsolutePaths,
        )
        : stored;
      if (!targets || targets.has(path)) {
        yield [path, position];
      }
    }
  }
}

export async function readPositionDeletes(
  io: FileIO,
  file: ContentFileDescriptor,
  encryption?: EncryptionOptions,
  orc?: OrcKeyOptions,
  scan?: PositionReadOptions & { indexLimit?: number },
): Promise<PositionDeleteRows> {
  const { targets, indexLimit = positionDeleteCacheEntries } = scan ?? {};
  const projection = positionProjection(file, orc, scan ?? {});
  const open =
    scan && file.format === 'PARQUET' && file.keyMetadata == null
      ? scanRangeOpeners.get(io)
      : undefined;
  if (open && scan) {
    const ranges = await open(file.path, file.fileSize, scan.signal);
    if (ranges) {
      return readCachedPositions(
        file, ranges, projection, scan.signal, targets, indexLimit,
      );
    }
  }
  return collectPositionDeletes(
    file,
    readRowBatches(
      io,
      file,
      positionSchema,
      projection,
      encryption,
      undefined,
      open !== undefined,
    ),
    targets,
    indexLimit,
  );
}

/**
 * Whether rows read from a cached position delete file still describe this
 * delete file entry.
 */
export function samePositionDeleteFile(
  cached: ContentFileDescriptor,
  file: ContentFileDescriptor,
): boolean {
  return (
    cached.format === file.format &&
    cached.fileSize === file.fileSize &&
    cached.recordCount === file.recordCount &&
    cached.legacyAbsolutePaths === file.legacyAbsolutePaths &&
    sameFileKeyMetadata(cached.keyMetadata, file.keyMetadata)
  );
}
