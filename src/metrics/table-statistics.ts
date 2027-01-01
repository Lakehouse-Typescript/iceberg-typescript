import { captureReadLimits } from '../io/read/limits.js';
import { IcebergError } from '../errors.js';
import { randomUUID } from 'node:crypto';
import {
  encryptionWriter,
  openEncryptedRange,
  readEncrypted,
  sealFile,
  unwrapSnapshotKey,
  wrapSnapshotKey,
} from '../encryption/index.js';
import type {
  EncryptionOptions,
  EncryptionWriteOptions,
} from '../encryption/index.js';
import { openRangeFile } from '../io/files/file-io.js';
import type { FileIO, WritableFileIO } from '../io/files/file-io.js';
import { fieldPath, nestedValue } from '../metadata/schema/fields.js';
import { geospatialType } from '../geospatial/index.js';
import {
  asLong,
  schemaFor,
  selectSnapshot,
  statisticsBlobMetadata,
  withMetadataErrors,
} from '../metadata/index.js';
import {
  isStatisticsPath, statisticsSnapshotId, tableStatisticsEntries,
  tableStatisticsFile,
} from '../metadata/metrics/statistics.js';
import type {
  EncryptedKey,
  LongLike,
  PartitionStatisticsFile,
  SnapshotSelection,
  TableMetadata,
  TableStatisticsFile,
} from '../metadata/index.js';
import { encodeSingleValue, hasBounds } from './index.js';
import type { OrcKeyOptions } from '../orc/read/encryption.js';
import { encodePuffin, openPuffin, puffinTableWriteLimits }
  from '../puffin/index.js';
import type {
  PuffinBlob, PuffinFile, PuffinReadOptions, PuffinWriteOptions,
} from '../puffin/index.js';
import { scanRows } from '../scan/index.js';
import { AlphaThetaSketch } from './theta.js';
import { binary } from '../values/index.js';
import { childLocation } from '../write/index.js';

export interface StatisticsBlobInput extends Omit<
  PuffinBlob,
  'snapshot-id' | 'sequence-number'
> {
  'snapshot-id'?: LongLike;
  'sequence-number'?: LongLike;
}
type StatisticsEncryption =
  | { encrypt?: false; encryption?: EncryptionOptions }
  | { encrypt: true; encryption: EncryptionWriteOptions };

export interface StatisticsCommitOptions {
  /**
   * Retry a confirmed conflict using the file already staged for the selected
   * snapshot.
   */
  retries?: number;
  signal?: AbortSignal | undefined;
}

export interface StagedStatistics<T extends PartitionStatisticsFile> {
  file: T;
  keys?: EncryptedKey[];
  wrappingKey?: EncryptedKey;
}

export type WriteTableStatisticsOptions = SnapshotSelection &
  PuffinWriteOptions &
  StatisticsEncryption &
  StatisticsCommitOptions;
export interface ReadTableStatisticsOptions
  extends SnapshotSelection,
    Pick<PuffinReadOptions, 'maxDecodedBytes' | 'readLimits'> {
  signal?: AbortSignal | undefined;
  encryption?: EncryptionOptions;
  /** Select a registered Puffin file by its resolved path. */
  path?: string;
}
export interface DistinctValueStatisticsOptions extends SnapshotSelection {
  encryption?: EncryptionOptions;
  orc?: OrcKeyOptions;
}
export type WriteDistinctValueStatisticsOptions = WriteTableStatisticsOptions &
  Pick<DistinctValueStatisticsOptions, 'orc'>;

const statsKeyPrefix = Buffer.from('PFS1');

function sameEncryptionKey(
  left: EncryptedKey | undefined,
  right: EncryptedKey,
): boolean {
  return (
    left?.['encrypted-key-metadata'] === right['encrypted-key-metadata'] &&
    left['encrypted-by-id'] === right['encrypted-by-id'] &&
    left.properties?.KEY_TIMESTAMP === right.properties?.KEY_TIMESTAMP
  );
}

export function statisticsKeysToAdd(
  table: TableMetadata,
  {
    keys = [],
    wrappingKey,
  }: Pick<StagedStatistics<PartitionStatisticsFile>, 'keys' | 'wrappingKey'>,
): EncryptedKey[] {
  const existing = table['encryption-keys'] ?? [];
  if (
    wrappingKey &&
    !keys.some((key) => key['key-id'] === wrappingKey['key-id']) &&
    !sameEncryptionKey(
      existing.find((key) => key['key-id'] === wrappingKey['key-id']),
      wrappingKey,
    )
  ) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'The wrapping key for staged table statistics changed',
    );
  }
  return keys.filter((key) => {
    const current = existing.find(
      (candidate) => candidate['key-id'] === key['key-id'],
    );
    if (!current) {
      return true;
    }
    if (!sameEncryptionKey(current, key)) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Conflicting encryption key ${key['key-id']
          } for staged table statistics`,
      );
    }
    return false;
  });
}

export async function computeDistinctValueStatistics(
  io: FileIO,
  table: TableMetadata,
  fieldIds: readonly number[],
  options: DistinctValueStatisticsOptions = {},
): Promise<PuffinBlob[]> {
  const snapshot = selectSnapshot(table, options);
  if (!snapshot || !fieldIds.length) {
    return [];
  }
  if (new Set(fieldIds).size !== fieldIds.length) {
    throw new IcebergError('INVALID_ARGUMENT', 'Duplicate statistics field ID');
  }
  const snapshotId = snapshot['snapshot-id'];
  const schema = schemaFor(
    table,
    snapshot['schema-id'] ?? table['current-schema-id'],
  );
  const columns = fieldIds.map((id) => {
    const path = fieldPath(schema.fields, id);
    const type = path?.at(-1)?.type;
    if (!path || typeof type !== 'string') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `No primitive statistics field with ID ${id}`,
      );
    }
    const spatial = geospatialType(type) !== undefined;
    if (!spatial && !hasBounds(type)) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Distinct-value statistics do not support ${type}`,
      );
    }
    return { id, type, spatial, path, sketch: new AlphaThetaSketch() };
  });
  const projection = columns.map((column) =>
    column.path.map((field) => field.name),
  );
  const keyProvider = options.orc?.keyProvider;
  const scan = {
    snapshotId,
    columns: projection,
    ...(options.encryption && { encryption: options.encryption }),
    ...(keyProvider && { orc: { keyProvider } }),
  };
  for await (const row of scanRows(io, table, scan)) {
    for (const { type, spatial, path, sketch } of columns) {
      const value = nestedValue(row, path);
      if (value !== null) {
        sketch.update(spatial ? binary(value) : encodeSingleValue(type, value));
      }
    }
  }
  return columns.map(({ id, sketch }) => {
    const { data, estimate } = sketch.compact();
    return {
      type: 'apache-datasketches-theta-v1',
      fields: [id],
      data,
      'compression-codec': 'zstd',
      'snapshot-id': snapshotId,
      'sequence-number': snapshot['sequence-number'] ?? 0n,
      properties: { ndv: String(estimate) },
    };
  });
}

export async function readTableStatistics(
  io: FileIO,
  table: TableMetadata,
  options: ReadTableStatisticsOptions = {},
): Promise<PuffinFile | undefined> {
  options = captureReadLimits(options);
  const snapshot = selectSnapshot(table, options);
  if (!snapshot) {
    return;
  }
  const raw = tableStatisticsEntries(table).find(
    (file) => statisticsSnapshotId(file) === snapshot['snapshot-id'] &&
      (options.path === undefined ||
        (isStatisticsPath(file) && file['statistics-path'] === options.path)),
  );
  if (raw === undefined) {
    return;
  }
  const descriptor = withMetadataErrors(() => tableStatisticsFile(raw));
  return readRegisteredTableStatistics(io, table, descriptor, options);
}

export async function readRegisteredTableStatistics(
  io: FileIO,
  table: TableMetadata,
  descriptor: TableStatisticsFile,
  options: ReadTableStatisticsOptions,
): Promise<PuffinFile> {
  const path = descriptor['statistics-path'];
  const size = descriptor['file-size-in-bytes'];
  const readOptions = {
    footerSize: descriptor['file-footer-size-in-bytes'],
    ...(options.signal !== undefined && { signal: options.signal }),
    ...(options.maxDecodedBytes !== undefined && {
      maxDecodedBytes: options.maxDecodedBytes,
    }),
    ...(options.readLimits !== undefined && { readLimits: options.readLimits }),
  };
  if (descriptor['key-metadata'] !== undefined) {
    const encoded = Buffer.from(descriptor['key-metadata'], 'base64');
    if (!encoded.length) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid statistics key metadata',
      );
    }
    const key = encoded
      .subarray(0, statsKeyPrefix.length)
      .equals(statsKeyPrefix)
      ? await unwrapSnapshotKey(
          table,
          encoded.subarray(statsKeyPrefix.length).toString('utf8'),
          options.encryption,
          'Puffin statistics',
        )
      : encoded;
    options.signal?.throwIfAborted();
    const ranges = await openEncryptedRange(
      io, path, key, size, options.signal,
    );
    return openPuffin(
      ranges ?? (await readEncrypted(io, path, key, size, options.signal)),
      readOptions,
    );
  }
  const ranges = await openRangeFile(io, path, size, options.signal);
  if (ranges) {
    return openPuffin(ranges, readOptions);
  }
  const bytes = await io.read(path, options.signal);
  if (BigInt(bytes.length) !== size) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected statistics file length in ${path}`,
    );
  }
  return openPuffin(bytes, readOptions);
}

export async function stageTableStatistics(
  io: WritableFileIO,
  table: TableMetadata,
  root: string,
  blobs: readonly StatisticsBlobInput[],
  options: WriteTableStatisticsOptions,
): Promise<StagedStatistics<TableStatisticsFile> | undefined> {
  const snapshot = selectSnapshot(table, options);
  if (!snapshot || !blobs.length) {
    return;
  }
  const encryption = options.encrypt
    ? encryptionWriter(table, options.encryption)
    : undefined;
  if (options.encrypt && !encryption) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Encrypted statistics require a v3 table with encryption.key-id',
    );
  }
  const id = snapshot['snapshot-id'];
  const sequence = snapshot['sequence-number'] ?? 0n;
  const puffin = encodePuffin(
    blobs.map((blob) => ({
      ...blob,
      'snapshot-id': asLong(
        blob['snapshot-id'] ?? id,
        'statistics blob snapshot ID',
      ),
      'sequence-number': asLong(
        blob['sequence-number'] ?? sequence,
        'statistics blob sequence number',
      ),
    })),
    { ...options, ...puffinTableWriteLimits(table.properties, options) },
  );
  const { bytes, keyMetadata } = sealFile(puffin.bytes, encryption);
  const key =
    encryption && keyMetadata
      ? await wrapSnapshotKey(table, keyMetadata, encryption)
      : undefined;
  const path = childLocation(root, `stats-${id}-${randomUUID()}.puffin`);
  await io.write(path, bytes);
  return {
    file: {
      'snapshot-id': id,
      'statistics-path': path,
      'file-size-in-bytes': BigInt(bytes.length),
      'file-footer-size-in-bytes': puffin.footerSize,
      'blob-metadata': puffin.blobs.map(statisticsBlobMetadata),
      ...(key && {
        'key-metadata': Buffer.concat([
          statsKeyPrefix,
          Buffer.from(key.keyId),
        ]).toString('base64'),
      }),
    },
    ...(key && { keys: key.added, wrappingKey: key.wrappingKey }),
  };
}
