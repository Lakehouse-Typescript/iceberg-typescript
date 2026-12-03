import { hasParquetPageLimits } from '../../io/read/limits.js';
import type { RowBatch } from '../../rows/batches.js';
import type { Row } from '../../rows/index.js';
import type { Field, Schema, TableMetadata } from '../../metadata/index.js';
import type { EqualityKeyIndex } from '../../deletes/equality-key-index.js';
import { nestedValue, includePath } from '../../metadata/schema/fields.js';
import { IcebergError } from '../../errors.js';
import { LocalReadCache } from '../../io/local/read-cache.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { ReadProjection, StoredFieldPath }
  from '../../io/read/projection.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { readRowBatches, readRows } from '../../io/read/data-file.js';
import { equalityKeyIndex } from '../../deletes/equality-key-index.js';
import { scanRangeOpeners } from '../../io/files/file-io.js';
import { sameFileKeyMetadata } from '../../encryption/index.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export interface EqualityDelete {
  paths: Field[][];
  keys: EqualityKeyIndex;
  matches(row: Row): boolean;
}

export function rowKeyReaders(
  paths: readonly Field[][],
): ((row: Row) => unknown)[] {
  return paths.map((path) => {
    if (path.length > 1) {
      return (row) => nestedValue(row, path);
    }
    const [head] = path;
    if (!head) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Empty equality delete field path',
      );
    }
    const { name } = head;
    return (row) => (Object.hasOwn(row, name) ? (row[name] ?? null) : null);
  });
}

const cachedEqualityKeys = new LocalReadCache<{
  keys: EqualityKeyIndex;
  bytes: number;
}>(2 * bytesPerMebibyte, (value) => 256 + value.bytes);

export async function readEqualityFieldPaths(
  io: FileIO,
  file: ContentFileDescriptor,
  schema: Schema,
  projection: ReadProjection,
  encryption: EncryptionOptions | undefined,
): Promise<StoredFieldPath> {
  let paths: StoredFieldPath | undefined;
  const batches = readRowBatches(
    io,
    file,
    schema,
    {
      ...projection,
      resolveSchema(_fieldType, fieldPath) {
        paths = fieldPath;
        return null;
      },
    },
    encryption,
  );
  try {
    await batches.next();
  } finally {
    await batches.return();
  }
  if (!paths) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Missing stored schema in ${file.path}`,
    );
  }
  return paths;
}

async function collectEqualityColumns(
  batches: AsyncIterable<RowBatch, unknown, unknown>,
  add: (row: Row) => void,
  addValue: (value: unknown) => void,
): Promise<void> {
  const values: unknown[] = [];
  const target = [values];
  for await (const batch of batches) {
    const columns = batch.readColumns?.();
    if (!columns) {
      for (const row of batch) {
        add(row);
      }
      continue;
    }
    for (let offset = 0; offset < columns.rowCount;) {
      const count = Math.min(4096, columns.rowCount - offset);
      columns.appendTo(target, count);
      for (const value of values) {
        addValue(value ?? null);
      }
      values.length = 0;
      offset += count;
    }
    columns.finish?.();
  }
}

export async function readEqualityKeys(
  io: FileIO,
  file: ContentFileDescriptor,
  schema: Schema,
  paths: Field[][],
  projection: ReadProjection,
  encryption: EncryptionOptions | undefined,
  metadata: TableMetadata,
  reserve: (bytes: number) => void,
): Promise<EqualityKeyIndex> {
  let equalityProjection: Field[] = [];
  const types = paths.map((path) => {
    const leaf = path.at(-1);
    if (!leaf) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Empty equality delete field path',
      );
    }
    equalityProjection = includePath(equalityProjection, path);
    return leaf.type;
  });
  let retainedBytes = 0;
  const reserveKey = (bytes: number): void => {
    reserve(bytes);
    retainedBytes += bytes;
  };
  const keys = equalityKeyIndex(types);
  const { add } = keys.bind(rowKeyReaders(paths), reserveKey);
  const projected = { ...schema, fields: equalityProjection };
  const ids = paths.map((path) => path.map((field) => field.id));
  const readProjection: ReadProjection = {
    ...projection,
    validateStoredSchema(hasField) {
      for (const path of ids) {
        if (!hasField(path)) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Missing equality field ID ${path.at(-1)} in delete file ${file
              .path}`,
          );
        }
      }
    },
  };
  const direct =
    paths.length === 1 && paths[0]?.length === 1 ? paths[0][0] : undefined;
  if (!direct) {
    for await (const row of readRows(
      io,
      file,
      projected,
      readProjection,
      encryption,
    )) {
      add(row);
    }
    return keys;
  }

  const addValue = keys.bind<unknown>([(value) => value], reserveKey).add;
  const open =
    direct.type === 'int' &&
    direct.required &&
    direct['initial-default'] === undefined &&
    !projection.nameMapping &&
    file.keyMetadata == null &&
    file.format === 'PARQUET'
      ? scanRangeOpeners.get(io)
      : undefined;
  const ranges = open ? await open(file.path, file.fileSize) : undefined;
  const cacheKey =
    ranges?.fingerprint === undefined ||
    hasParquetPageLimits(projection.readLimits)
      ? undefined
      : JSON.stringify([file.path, ranges.fingerprint, direct.id, direct.name]);

  try {
    const cached =
      cacheKey === undefined ? undefined : cachedEqualityKeys.get(cacheKey);
    if (cached) {
      reserve(cached.bytes);
      return cached.keys;
    }
    const batches = ranges
      ? (await import('../../parquet/read/plaintext.js'))
          .decodeParquetFileBatches(ranges, projected, readProjection)
      : readRowBatches(
          io,
          file,
          projected,
          readProjection,
          encryption,
          metadata,
        );
    await collectEqualityColumns(batches, add, addValue);
    if (cacheKey !== undefined) {
      cachedEqualityKeys.set(cacheKey, { keys, bytes: retainedBytes });
    }
    return keys;
  } finally {
    await ranges?.close();
  }
}

/**
 * Whether keys read from a cached equality delete file still describe this
 * delete file entry.
 */
export function sameEqualityDeleteFile(
  cached: ContentFileDescriptor,
  file: ContentFileDescriptor,
): boolean {
  if (cached === file) {
    return true;
  }
  const ids = file.equalityIds;
  const cachedIds = cached.equalityIds;
  return (
    ids != null &&
    cachedIds != null &&
    cached.format === file.format &&
    cached.fileSize === file.fileSize &&
    cached.recordCount === file.recordCount &&
    sameFileKeyMetadata(cached.keyMetadata, file.keyMetadata) &&
    cachedIds.length === ids.length &&
    cachedIds.every((id, index) => id === ids[index])
  );
}
