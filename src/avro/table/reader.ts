import type { Row } from '../../rows/index.js';
import type { Schema, SchemaInput } from '../../metadata/index.js';
import { cloneSchema } from '../../metadata/schema/schema.js';
import { onFileRowCount, type AvroReadProjection }
  from '../../io/read/projection.js';
import type { RowBatch } from '../../rows/batches.js';
import {
  readAvroHeader,
  readAvroBlockPrefix,
  AVRO_SYNC_BYTES,
  avroBlockPayload,
  avroBlockLimits,
} from '../container/index.js';
import { IcebergError } from '../../errors.js';
import { captureReadLimits, checkReadLimit } from '../../io/read/limits.js';
import type { AvroReadLimitOptions, RangeReadLimitOptions }
  from '../../io/read/limits.js';
import {
  planAvroBlockReader,
  avroLocalBlocks,
} from '../records/row-batches.js';
import { bufferRangeFile } from '../../io/files/file-io.js';
import type { LocalReadIdentity } from '../../io/types.js';
import type { BufferRangeFile, RangeFile } from '../../io/files/file-io.js';
import { withRangeReadBudget } from '../../io/read/budget.js';
import { rowsFromBatches } from '../../rows/batches.js';
import { avroRowProjector } from '../projection/index.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

export const AVRO_READ_WINDOW = 64 * bytesPerKibibyte;

function validateEmptyBlock(payload: Buffer): void {
  if (payload.length !== 0) {
    throw new IcebergError(
      'CORRUPT_DATA', 'Unexpected data after Avro records',
    );
  }
}

export function* decodeAvroBatches(
  input: Uint8Array,
  schema: Schema,
  options: AvroReadProjection = {},
): Iterable<RowBatch, unknown, unknown> {
  const limits = avroBlockLimits(options.readLimits);
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const header = readAvroHeader(bytes, true);
  if (!header) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Avro header');
  }
  const project = avroRowProjector(header.schema, schema, options);
  const reportCount = options[onFileRowCount];
  if (!project && !reportCount) {
    return;
  }
  const readBlock = project && planAvroBlockReader(
    header, schema, options, project, false, limits.collectionItems,
  );
  let rows = 0n;
  let position = header.offset;
  while (position < bytes.length) {
    const { count, size, offset } = readAvroBlockPrefix(
      bytes, position, limits,
    );
    const end = offset + size + AVRO_SYNC_BYTES;
    if (end > bytes.length) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Avro block');
    }
    const load = () =>
      avroBlockPayload(
        header, bytes.subarray(offset, end), size, limits.decodedBytes,
      );
    if (!readBlock) {
      assertBlockSync(bytes.subarray(end - AVRO_SYNC_BYTES, end), header.sync);
    } else if (count === 0) {
      validateEmptyBlock(load());
    } else {
      yield readBlock(count, load);
    }
    if (reportCount) {
      rows += BigInt(count);
    }
    position = end;
  }
  reportCount?.(rows);
}

export async function* decodeAvroFileBatches(
  file: BufferRangeFile,
  schema: Schema,
  options: AvroReadProjection = {},
  local?: LocalReadIdentity,
): AsyncGenerator<RowBatch, void, unknown> {
  const limits = avroBlockLimits(options.readLimits);
  let window = await file.read(0, Math.min(AVRO_READ_WINDOW, file.size));
  let start = 0;
  const slice = (offset: number, length: number): Buffer | undefined => {
    const index = offset - start;
    if (index + length <= window.length) {
      return window.subarray(index, index + length);
    }
  };
  const refill = async (offset: number, length: number): Promise<Buffer> => {
    // A range source can reuse its buffer on the next read.
    const previous = Buffer.from(window.subarray(offset - start));
    const nextSize = Math.min(
      file.size - offset,
      Math.max(length, AVRO_READ_WINDOW),
    );
    const next = await file.read(
      offset + previous.length,
      nextSize - previous.length,
    );
    window = previous.length ? Buffer.concat([previous, next]) : next;
    start = offset;
    return window.subarray(0, length);
  };
  let header = readAvroHeader(window, true);
  while (!header && window.length < file.size) {
    header = readAvroHeader(
      await refill(0, Math.min(window.length * 2, file.size)),
      true,
    );
  }
  if (!header) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Avro header');
  }
  const project = avroRowProjector(header.schema, schema, options);
  const reportCount = options[onFileRowCount];
  if (!project && !reportCount) {
    return;
  }
  const cacheFile =
    local && header.codec !== 'null'
      ? avroLocalBlocks.repeatedFile(local.path, local.fingerprint)
      : undefined;
  const readBlock = project && planAvroBlockReader(
    header, schema, options, project, cacheFile !== undefined,
    limits.collectionItems,
  );

  let rows = 0n;
  let position = header.offset;
  while (position < file.size) {
    // A block begins with two signed Avro longs, each at most 10 bytes.
    const prefixLength = Math.min(20, file.size - position);
    const prefix =
      slice(position, prefixLength) ?? (await refill(position, prefixLength));
    const block = readAvroBlockPrefix(prefix, 0, limits);
    const offset = position + block.offset;
    const length = block.size + AVRO_SYNC_BYTES;
    if (length > file.size - offset) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Avro block');
    }
    if (reportCount) {
      rows += BigInt(block.count);
    }
    if (!readBlock) {
      const markerOffset = offset + block.size;
      const marker = slice(markerOffset, AVRO_SYNC_BYTES) ??
        (await refill(markerOffset, AVRO_SYNC_BYTES));
      assertBlockSync(marker, header.sync);
      position = offset + length;
      continue;
    }
    const key =
      cacheFile === undefined
        ? undefined
        : cacheFile + '/' + offset + '/' + block.count + '/' + block.size;
    const cached = key === undefined ? undefined : avroLocalBlocks.get(key);
    let load: () => Buffer;
    if (cached) {
      // Check the block boundary on cache hits while skipping its compressed
      // payload.
      const markerOffset = offset + block.size;
      const marker =
        slice(markerOffset, AVRO_SYNC_BYTES) ??
        (await refill(markerOffset, AVRO_SYNC_BYTES));
      load = () => {
        assertBlockSync(marker, header.sync);
        checkReadLimit(
          cached.payload.length, limits.decodedBytes, 'Avro decoded block size',
          'bytes', 'avroDecodedBlockBytes',
        );
        return cached.payload;
      };
    } else {
      const data = slice(offset, length) ?? (await refill(offset, length));
      const read = () =>
        avroBlockPayload(header, data, block.size, limits.decodedBytes);
      load =
        key === undefined
          ? read
          : () =>
              avroLocalBlocks.read(key, () => ({ payload: read() })).payload;
    }
    if (block.count === 0) {
      validateEmptyBlock(load());
    } else {
      yield readBlock(block.count, load, key);
    }
    position = offset + length;
  }
  reportCount?.(rows);
}

function assertBlockSync(marker: Buffer, expected: Uint8Array): void {
  if (!marker.equals(expected)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Avro sync marker');
  }
}

export type AvroFileReadOptions =
  AvroReadProjection<AvroReadLimitOptions & RangeReadLimitOptions>;

export function decodeAvroFile(
  file: RangeFile,
  schema: SchemaInput,
  options: AvroFileReadOptions = {},
): AsyncGenerator<Row, void, unknown> {
  options = captureReadLimits(options);
  const bounded = withRangeReadBudget(
    file, options.readLimits?.inFlightReadBytes,
  );
  return rowsFromBatches(
    decodeAvroFileBatches(
      bufferRangeFile(bounded), cloneSchema(schema), options,
    ),
  );
}
