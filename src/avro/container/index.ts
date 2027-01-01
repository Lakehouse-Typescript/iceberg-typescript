import type { AvroSchema } from '../schema/index.js';
import { longType, skippedAvroRow } from '../schema/type.js';
import type { AvroDatumType } from '../schema/type.js';
import { randomBytes } from '../../runtime/random.js';
import { stringifyIcebergJson } from '../../metadata/json.js';
import { IcebergError } from '../../errors.js';
import type { AvroCodec } from './block-codecs.js';
import { MAX_BLOCK_BYTES, compressBlock, decompress } from './block-codecs.js';
import { checkReadLimit, copyReadLimits, readLimit }
  from '../../io/read/limits.js';
import type { AvroReadLimitOptions, ReadLimits } from '../../io/read/limits.js';
import {
  AvroCursor, AvroWriter, maxAvroCollectionItems,
} from '../records/datum.js';
import { TruncatedAvroRecord } from './wire-cursor.js';
import {
  AVRO_SYNC_BYTES, containerSchema, corruptData, headerSchema, magic,
  metadataType, parseAvroHeader,
} from './header.js';
import type { AvroHeader } from './header.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

export { AVRO_SYNC_BYTES, readAvroHeader, updateAvroHeaderMetadata }
  from './header.js';
export type { AvroHeader } from './header.js';

export { compile, compileAvroArrayProjection } from '../schema/type.js';
export type { AvroArrayCursor } from '../schema/type.js';
export { avroWriteCompression } from './block-codecs.js';
export type { AvroCodec, AvroCompression } from './block-codecs.js';

const oneAvroRecord = Buffer.from([2]);
let syncEntropy = Buffer.alloc(0);
let syncOffset = 0;

function avroSyncMarker(): Buffer {
  if (syncOffset === syncEntropy.length) {
    syncEntropy = randomBytes(128 * AVRO_SYNC_BYTES);
    syncOffset = 0;
  }
  const marker = Buffer.allocUnsafeSlow(AVRO_SYNC_BYTES);
  syncEntropy.copy(marker, 0, syncOffset, syncOffset + AVRO_SYNC_BYTES);
  syncOffset += AVRO_SYNC_BYTES;
  return marker;
}

export function encodeAvro(
  schema: AvroSchema,
  records: Iterable<unknown, unknown, unknown>,
  metadata: Record<string, string> = {},
  codec: AvroCodec = 'deflate',
  level?: number,
  cacheSchema = false,
): Buffer {
  const encoder = avroChunkEncoder(schema, metadata, codec, level, {
    cacheSchema,
  });
  return Buffer.concat([...encoder.header, ...encoder.blocks(records)]);
}

interface AvroEncoderOptions {
  cacheSchema?: boolean;
  completeRecords?: boolean;
  collectionItems?: number;
}

export function avroChunkEncoder(
  schema: AvroSchema,
  metadata: Record<string, string>,
  codec: AvroCodec,
  level?: number,
  {
    cacheSchema = false, completeRecords = false, collectionItems,
  }: AvroEncoderOptions = {},
) {
  const schemaText = cacheSchema ? stringifyIcebergJson(schema) : undefined;
  const { type } =
    schemaText === undefined
      ? containerSchema(schema, completeRecords)
      : headerSchema(schemaText, true, completeRecords);
  return encodeAvroChunks(
    type,
    Buffer.from(schemaText ?? stringifyIcebergJson(schema)),
    metadata,
    codec,
    level,
    collectionItems,
  );
}

/**
 * Prepares an internal writer for a fixed schema. Each file still gets its own
 * header and sync marker.
 */
export function prepareAvroWriter(schema: AvroSchema) {
  const text = stringifyIcebergJson(schema);
  const { type } = headerSchema(text, true);
  const schemaBytes = Buffer.from(text);
  return <Row>(
    records: readonly Row[],
    project: (row: Row) => unknown,
    metadata: Record<string, string>,
    codec: AvroCodec,
    level?: number,
  ): Buffer => {
    const count = records.length;
    const first = count === 1 ? records[0] : undefined;
    if (first !== undefined) {
      const raw = type.toBuffer(project(first));
      if (raw.length > MAX_BLOCK_BYTES) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'Avro record exceeds the block size limit',
        );
      }
      const header = avroHeader(schemaBytes, metadata, codec);
      const data = compressBlock(codec, raw, level);
      if (data.length > MAX_BLOCK_BYTES) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'Compressed Avro block exceeds the size limit',
        );
      }
      return Buffer.concat([
        ...header,
        oneAvroRecord,
        longType.toBuffer(BigInt(data.length)),
        data,
        header[2],
      ]);
    }
    function* projected() {
      for (let index = 0; index < count; index++) {
        const row = records[index];
        yield row === undefined ? row : project(row);
      }
    }
    const encoder = encodeAvroChunks(type, schemaBytes, metadata, codec, level);
    return Buffer.concat([...encoder.header, ...encoder.blocks(projected())]);
  };
}

function avroHeader(
  schemaBytes: Buffer,
  metadata: Record<string, string>,
  codec: AvroCodec,
): [Buffer, Buffer, Buffer] {
  const sync = avroSyncMarker();
  const attributes = Object.fromEntries(
    Object.entries({
      ...metadata,
      'avro.schema': schemaBytes,
      'avro.codec': codec,
    }).map(([key, value]) => [
      key,
      typeof value === 'string' ? Buffer.from(value) : value,
    ]),
  );
  return [magic, metadataType.toBuffer(attributes), sync];
}

function encodeAvroChunks(
  type: AvroDatumType,
  schemaBytes: Buffer,
  metadata: Record<string, string>,
  codec: AvroCodec,
  level?: number,
  collectionItems?: number,
) {
  const header = avroHeader(schemaBytes, metadata, codec);
  const sync = header[2];
  function* emit(raw: Buffer, count: number) {
    const data = compressBlock(codec, raw, level);
    if (data.length > MAX_BLOCK_BYTES) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Compressed Avro block exceeds the size limit',
      );
    }
    yield longType.toBuffer(BigInt(count));
    yield longType.toBuffer(BigInt(data.length));
    yield data;
    yield sync;
  }
  function* blocks(
    records: Iterable<unknown, unknown, unknown>,
  ): Generator<Buffer, void, unknown> {
    let block: AvroWriter | undefined;
    let count = 0;
    for (const row of records) {
      block ??= new AvroWriter(collectionItems);
      const start = block.beginRecord();
      type.writeTo(block, row);
      count++;
      if (block.size < 64 * bytesPerKibibyte && count < bytesPerKibibyte) {
        continue;
      }
      const raw = block.finish();
      // A legal record can put the block over the hard limit. Split at its
      // start without reading the input a second time.
      if (raw.length > MAX_BLOCK_BYTES) {
        yield* emit(raw.subarray(0, start), count - 1);
        yield* emit(raw.subarray(start), 1);
      } else {
        yield* emit(raw, count);
      }
      block = undefined;
      count = 0;
    }
    if (block) {
      yield* emit(block.finish(), count);
    }
  }
  return { header, blocks };
}

export interface AvroContainer {
  schema: AvroSchema;
  metadata: Record<string, Buffer>;
  records: Iterable<unknown, unknown, unknown>;
}

interface AvroBlockReadLimits {
  storedBytes: number;
  decodedBytes: number;
  records: number;
  collectionItems: number;
}

const defaultAvroBlockLimits: AvroBlockReadLimits = {
  storedBytes: MAX_BLOCK_BYTES,
  decodedBytes: MAX_BLOCK_BYTES,
  records: 10_000_000,
  collectionItems: maxAvroCollectionItems,
};

export function avroBlockLimits(
  limits?: AvroReadLimitOptions,
): AvroBlockReadLimits {
  if (!limits) {
    return defaultAvroBlockLimits;
  }
  return {
    storedBytes: readLimit(
      limits.avroStoredBlockBytes, MAX_BLOCK_BYTES, 'avroStoredBlockBytes',
    ),
    decodedBytes: readLimit(
      limits.avroDecodedBlockBytes, MAX_BLOCK_BYTES, 'avroDecodedBlockBytes',
    ),
    records: readLimit(
      limits.avroBlockRecords, defaultAvroBlockLimits.records,
      'avroBlockRecords',
    ),
    collectionItems: readLimit(
      limits.avroCollectionItems, maxAvroCollectionItems,
      'avroCollectionItems',
    ),
  };
}

export function readAvroBlockPrefix(
  bytes: Buffer,
  position: number,
  limits: AvroBlockReadLimits,
): { count: number; size: number; offset: number } {
  const countByte = bytes[position];
  const sizeByte = bytes[position + 1];
  const extendedSize = sizeByte !== undefined && sizeByte >= 128;
  const sizeHigh = extendedSize ? bytes[position + 2] : 0;
  let rows: bigint | number;
  let length: bigint | number;
  let offset: number;
  if (
    countByte !== undefined && (countByte & 0x81) === 0 &&
    sizeByte !== undefined && (sizeByte & 1) === 0 &&
    sizeHigh !== undefined && sizeHigh < 128
  ) {
    // Small blocks carry a one-byte count and at most two bytes for size.
    rows = countByte >>> 1;
    length = ((sizeByte & 127) >>> 1) + sizeHigh * 64;
    offset = position + (extendedSize ? 3 : 2);
  } else {
    const cursor = new AvroCursor(bytes, position);
    rows = readBlockHeaderLong(cursor, 'count');
    length = readBlockHeaderLong(cursor, 'size');
    offset = cursor.offset;
  }

  checkReadLimit(
    rows, limits.records, 'Avro block record count', 'records',
    'avroBlockRecords',
  );
  checkReadLimit(
    length, limits.storedBytes, 'Avro stored block size', 'bytes',
    'avroStoredBlockBytes',
  );
  return { count: Number(rows), size: Number(length), offset };
}

function readBlockHeaderLong(
  cursor: AvroCursor, field: 'count' | 'size',
): bigint | number {
  try {
    const value = cursor.collectionBlockCount();
    if (value >= 0) {
      return value;
    }
  } catch (error) {
    if (!(error instanceof TruncatedAvroRecord)) {
      throw error;
    }
  }
  throw new IcebergError('CORRUPT_DATA', `Invalid Avro block ${field}`);
}

export interface AvroRecordDecoder {
  readonly type: AvroDatumType;
  readonly resolver?: ReturnType<AvroDatumType['createResolver']>;
}

export function avroBlockPayload(
  header: AvroHeader,
  bytes: Buffer,
  size: number,
  decodedBytes: number,
): Buffer {
  if (size + AVRO_SYNC_BYTES > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Avro block');
  }
  if (!bytes.subarray(size, size + AVRO_SYNC_BYTES).equals(header.sync)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Avro sync marker');
  }
  return decompress(header.codec, bytes.subarray(0, size), decodedBytes);
}

export function* readAvroBlock<T>(
  header: AvroHeader,
  load: () => Buffer,
  count: number,
  project: (row: unknown) => T,
  decoder?: AvroRecordDecoder,
  collectionItems?: number,
): IterableIterator<T, void, unknown> {
  const payload = load();
  const type = decoder?.type ?? header.type;
  const read = type.recordReader(decoder?.resolver);
  const cursor = new AvroCursor(payload, 0, collectionItems);
  for (let index = 0; index < count; index++) {
    let row: unknown;
    cursor.resetCollectionItems(collectionItems);
    try {
      row = read(cursor);
    } catch (error) {
      if (error instanceof TruncatedAvroRecord) {
        throw new IcebergError('CORRUPT_DATA', 'Truncated Avro record');
      }
      return corruptData(error);
    }
    if (!cursor.isValid()) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Avro record');
    }
    if (row !== skippedAvroRow) {
      yield project(row);
    }
  }
  if (cursor.offset !== payload.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected data after Avro records',
    );
  }
}

const rawAvroRow = (row: unknown): unknown => row;

export interface AvroReadOptions {
  readLimits?: AvroReadLimitOptions;
}

export function decodeAvro(
  input: Uint8Array,
  { readLimits }: AvroReadOptions = {},
): AvroContainer {
  const limits = avroBlockLimits(copyReadLimits(readLimits));
  return decodeAvroContainer(input, false, limits);
}

/**
 * For readers that consume Avro records without exposing their constructors.
 */
export function decodeInternalAvro(
  input: Uint8Array,
  project?: (header: AvroHeader) => AvroRecordDecoder | undefined,
  readLimits?: ReadLimits,
): AvroContainer {
  return decodeAvroContainer(input, true, avroBlockLimits(readLimits), project);
}

function decodeAvroContainer(
  input: Uint8Array,
  cacheType: boolean,
  limits: AvroBlockReadLimits,
  project?: (header: AvroHeader) => AvroRecordDecoder | undefined,
): AvroContainer {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const header = parseAvroHeader(bytes, cacheType);
  if (!header) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Avro header');
  }
  let decoder: AvroRecordDecoder | undefined;
  try {
    decoder = project?.(header);
  } catch (error) {
    // Keep the original schema error when building a projection fails.
    void header.type;
    throw error;
  }
  if (!decoder) {
    void header.type;
  }
  return {
    metadata: header.metadata,
    schema: header.schema,
    records: {
      *[Symbol.iterator]() {
        let position = header.offset;
        while (position < bytes.length) {
          const { count, size, offset } = readAvroBlockPrefix(
            bytes, position, limits,
          );
          yield* readAvroBlock(
            header,
            () => avroBlockPayload(
              header, bytes.subarray(offset), size, limits.decodedBytes,
            ),
            count,
            rawAvroRow,
            decoder,
            limits.collectionItems,
          );
          position = offset + size + AVRO_SYNC_BYTES;
        }
      },
    },
  };
}
