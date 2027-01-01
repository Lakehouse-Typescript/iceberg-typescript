import { decodeDeletionVector, type DeletionVector }
  from '../deletes/deletion-vector.js';
import { IcebergError } from '../errors.js';
import packageMetadata from '#package-metadata' with { type: 'json' };
import { bufferRangeFile, type RangeFile } from '../io/files/file-io.js';
import { withRangeReadBudget } from '../io/read/budget.js';
import {
  array,
  asLong,
  object,
  parseIcebergJson,
  statisticsBlobMetadata,
  string,
  stringifyIcebergJson,
} from '../metadata/index.js';
import type { StatisticsBlobMetadata } from '../metadata/index.js';
import { INT_MAX, positiveLongProperty, stringMap }
  from '../metadata/schema/values.js';
import { decodeUtf8 } from '../values/index.js';
import {
  captureReadLimits, checkReadLimit, checkWriteLimit, readLimit,
} from '../io/read/limits.js';
import type { PuffinReadLimitOptions, RangeReadLimitOptions }
  from '../io/read/limits.js';

import { compressPuffin, decompressPuffin } from './compression.js';
import { defaultPuffinBytes, puffinMagic } from './format.js';
const footerTailSize = 12;
const minimumFooterSize = puffinMagic.length + footerTailSize;
const createdBy = `${packageMetadata.name} version ${packageMetadata.version}`;

export type PuffinCodec = 'lz4' | 'zstd';
export interface PuffinBlob extends StatisticsBlobMetadata {
  data: Uint8Array;
  'compression-codec'?: PuffinCodec;
}
export interface PuffinBlobMetadata extends StatisticsBlobMetadata {
  offset: bigint;
  length: bigint;
  'compression-codec'?: string;
}
export interface PuffinWriteOptions {
  properties?: Record<string, string>;
  compressFooter?: boolean;
  /** Maximum decoded bytes in one blob. Defaults to 256 MiB. */
  maxBlobBytes?: number;
  /** Maximum decoded bytes in the footer payload. Defaults to 256 MiB. */
  maxFooterBytes?: number;
}
export interface PuffinReadOptions {
  signal?: AbortSignal | undefined;
  maxDecodedBytes?: number;
  readLimits?: PuffinReadLimitOptions & RangeReadLimitOptions;
  footerSize?: bigint;
}
export interface PuffinFile {
  blobs: readonly PuffinBlobMetadata[];
  footerSize: bigint;
  properties?: Record<string, string>;
  readBlob(index: number): Promise<Buffer>;
  readDeletionVector(index: number): Promise<DeletionVector>;
}

function properties(value: unknown): Record<string, string> | undefined {
  if (value === undefined) {
    return;
  }
  return stringMap(value, 'Puffin properties');
}

function storedPuffinLimit(decodedLimit: number, compressed: boolean): number {
  return compressed
    ? Math.min(
        Number.MAX_SAFE_INTEGER,
        decodedLimit + Math.ceil(decodedLimit / 255) + 65_536,
      )
    : decodedLimit;
}

export function puffinTableWriteLimits(
  properties: Readonly<Record<string, string>> | undefined,
  overrides?: PuffinWriteOptions,
): { maxBlobBytes: number; maxFooterBytes: number } {
  function propertySize(key: string): number {
    const value = properties?.[key];
    return value === undefined
      ? defaultPuffinBytes
      : Number(
        positiveLongProperty(value, key, BigInt(Number.MAX_SAFE_INTEGER)),
      );
  }
  return {
    maxBlobBytes: overrides?.maxBlobBytes ??
      propertySize('write.puffin.max-blob-bytes'),
    maxFooterBytes: overrides?.maxFooterBytes ??
      propertySize('write.puffin.max-footer-bytes'),
  };
}

function validateVectorDescriptor(
  descriptor: StatisticsBlobMetadata,
  codec: string | undefined,
  code: 'INVALID_ARGUMENT' | 'CORRUPT_DATA',
): void {
  if (codec !== undefined) {
    throw new IcebergError(
      code,
      'Puffin deletion vectors must be uncompressed',
    );
  }
  if (
    descriptor['snapshot-id'] !== -1n ||
    descriptor['sequence-number'] !== -1n
  ) {
    throw new IcebergError(
      code,
      'Puffin deletion vector snapshot ID and sequence number must be -1',
    );
  }
  if (!descriptor.properties?.['referenced-data-file']?.trim()) {
    throw new IcebergError(
      code,
      'Puffin deletion vector requires a referenced data file',
    );
  }
  if (!/^\d+$/.test(descriptor.properties.cardinality ?? '')) {
    throw new IcebergError(
      code,
      'Puffin deletion vector requires a non-negative cardinality',
    );
  }
}

function decodeVector(
  data: Uint8Array,
  descriptor: StatisticsBlobMetadata,
  code: 'INVALID_ARGUMENT' | 'CORRUPT_DATA',
): DeletionVector {
  let vector: DeletionVector;
  try {
    vector = decodeDeletionVector(data);
  } catch (cause) {
    if (code === 'CORRUPT_DATA' && cause instanceof IcebergError) {
      throw cause;
    }
    throw new IcebergError(code, 'Invalid Puffin deletion vector payload', {
      cause,
    });
  }
  if (descriptor.properties?.cardinality !== String(vector.cardinality)) {
    throw new IcebergError(code, 'Puffin deletion vector cardinality mismatch');
  }
  return vector;
}

export function encodePuffin(
  blobs: readonly PuffinBlob[],
  options: PuffinWriteOptions = {},
): { bytes: Buffer; blobs: PuffinBlobMetadata[]; footerSize: bigint } {
  const blobLimit = readLimit(
    options.maxBlobBytes, defaultPuffinBytes, 'maxBlobBytes',
  );
  const footerLimit = readLimit(
    options.maxFooterBytes, defaultPuffinBytes, 'maxFooterBytes',
  );
  const parts: Buffer[] = [puffinMagic];
  let offset = BigInt(puffinMagic.length);
  const indexed = blobs.map((blob) => {
    const descriptor = statisticsBlobMetadata(blob);
    const codec = blob['compression-codec'];
    if (descriptor.type === 'deletion-vector-v1') {
      validateVectorDescriptor(descriptor, codec, 'INVALID_ARGUMENT');
    }
    if (!(blob.data instanceof Uint8Array)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Puffin blob data must be bytes',
      );
    }
    checkWriteLimit(
      blob.data.byteLength, blobLimit, 'Decoded Puffin blob size',
    );
    const data = Buffer.from(
      blob.data.buffer, blob.data.byteOffset, blob.data.byteLength,
    );
    if (descriptor.type === 'deletion-vector-v1') {
      decodeVector(data, descriptor, 'INVALID_ARGUMENT');
    }
    const bytes = compressPuffin(data, codec);
    checkWriteLimit(
      bytes.length, storedPuffinLimit(blobLimit, codec !== undefined),
      'Stored Puffin blob size',
    );
    parts.push(bytes);
    const meta = {
      ...descriptor,
      offset,
      length: BigInt(bytes.length),
      ...(codec && { 'compression-codec': codec }),
    };
    offset += meta.length;
    return meta;
  });
  const fileProperties = {
    'created-by': createdBy,
    ...properties(options.properties),
  };
  const footerJson = stringifyIcebergJson({
    blobs: indexed, properties: fileProperties,
  });
  checkWriteLimit(
    Buffer.byteLength(footerJson), footerLimit, 'Decoded Puffin footer size',
  );
  const compressFooter = options.compressFooter === true;
  const payload = compressPuffin(
    Buffer.from(footerJson), compressFooter ? 'lz4' : undefined,
  );
  checkWriteLimit(
    payload.length,
    Math.min(INT_MAX, storedPuffinLimit(footerLimit, compressFooter)),
    'Stored Puffin footer size',
  );
  const tail = Buffer.alloc(footerTailSize);
  tail.writeInt32LE(payload.length);
  if (compressFooter) {
    tail[4] = 1;
  }
  puffinMagic.copy(tail, 8);
  return {
    bytes: Buffer.concat([...parts, puffinMagic, payload, tail]),
    blobs: indexed,
    footerSize: BigInt(payload.length + minimumFooterSize),
  };
}

function puffinBlobs(
  value: unknown,
  footerStart: number,
): PuffinBlobMetadata[] {
  const blobs = array(value, 'Puffin blobs').map((item) => {
    const raw = object(item, 'Puffin blob');
    const offset = asLong(raw.offset, 'Puffin blob offset');
    const length = asLong(raw.length, 'Puffin blob length');
    if (
      offset < BigInt(puffinMagic.length) ||
      length < 0n ||
      offset + length > BigInt(footerStart)
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Puffin blob is outside the data region',
      );
    }
    const descriptor = statisticsBlobMetadata(raw);
    const codec =
      raw['compression-codec'] === undefined
        ? undefined
        : string(raw['compression-codec'], 'Puffin codec');
    if (descriptor.type === 'deletion-vector-v1') {
      validateVectorDescriptor(descriptor, codec, 'CORRUPT_DATA');
    }
    return {
      ...descriptor,
      offset,
      length,
      ...(codec !== undefined && { 'compression-codec': codec }),
    };
  });
  let end = BigInt(puffinMagic.length);
  for (const blob of blobs
    .filter((blob) => blob.length !== 0n)
    .sort((a, b) => {
      if (a.offset < b.offset) {
        return -1;
      }
      if (a.offset > b.offset) {
        return 1;
      }
      return 0;
    })) {
    if (blob.offset < end) {
      throw new IcebergError('CORRUPT_DATA', 'Overlapping Puffin blobs');
    }
    end = blob.offset + blob.length;
  }
  return blobs;
}

export async function openPuffin(
  source: RangeFile | Uint8Array,
  options: PuffinReadOptions = {},
): Promise<PuffinFile> {
  options = captureReadLimits(options);
  const sourceFile =
    source instanceof Uint8Array
      ? {
          size: source.byteLength,
          read: async (offset: number, length: number) =>
            Buffer.from(source.subarray(offset, offset + length)),
        }
      : bufferRangeFile(
          withRangeReadBudget(source, options.readLimits?.inFlightReadBytes),
        );
  const file = {
    size: sourceFile.size,
    async read(offset: number, length: number): Promise<Buffer> {
      options.signal?.throwIfAborted();
      const bytes = await sourceFile.read(offset, length, options.signal);
      options.signal?.throwIfAborted();
      return bytes;
    },
  };
  const fallback = readLimit(
    options.maxDecodedBytes, defaultPuffinBytes, 'maxDecodedBytes',
  );
  const footerLimit = readLimit(
    options.readLimits?.puffinFooterBytes, fallback, 'puffinFooterBytes',
  );
  const blobLimit = readLimit(
    options.readLimits?.puffinBlobBytes, fallback, 'puffinBlobBytes',
  );
  if (
    !Number.isSafeInteger(file.size) ||
    file.size < puffinMagic.length + minimumFooterSize
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Puffin file');
  }
  const read = async (offset: number, length: number): Promise<Buffer> => {
    const bytes = await file.read(offset, length);
    if (bytes.length !== length) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Unexpected Puffin byte range length',
      );
    }
    return bytes;
  };
  const [leading, tail] = await Promise.all([
    read(0, 4),
    read(file.size - footerTailSize, footerTailSize),
  ]);
  if (!leading.equals(puffinMagic) || !tail.subarray(8).equals(puffinMagic)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Puffin file magic');
  }
  const flags = tail.readUInt32LE(4);
  if (flags > 1) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Puffin footer flags',
    );
  }
  const payloadSize = tail.readInt32LE();
  const footerSize = payloadSize + minimumFooterSize;
  const footerStart = file.size - footerSize;
  if (
    payloadSize <= 0 ||
    footerStart < puffinMagic.length ||
    (options.footerSize !== undefined &&
      BigInt(footerSize) !== options.footerSize)
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Puffin footer size');
  }
  checkReadLimit(
    payloadSize, storedPuffinLimit(footerLimit, !!flags), 'Puffin footer size',
    'bytes', 'puffinFooterBytes',
  );
  const footer = await read(footerStart, puffinMagic.length + payloadSize);
  if (!footer.subarray(0, 4).equals(puffinMagic)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Puffin footer magic');
  }
  const payload = decompressPuffin(
    footer.subarray(4), flags ? 'lz4' : undefined,
    footerLimit, 'Puffin footer decoded size', 'puffinFooterBytes',
  );
  let blobs: PuffinBlobMetadata[];
  let fileProperties: Record<string, string> | undefined;
  try {
    const metadata = object(
      parseIcebergJson(decodeUtf8(payload)), 'Puffin metadata',
    );
    blobs = puffinBlobs(metadata.blobs, footerStart);
    fileProperties = properties(metadata.properties);
  } catch (cause) {
    if (cause instanceof IcebergError && cause.icebergCode === 'CORRUPT_DATA') {
      throw cause;
    }
    throw new IcebergError('CORRUPT_DATA', 'Invalid Puffin footer metadata', {
      cause,
    });
  }
  return puffinFile(read, blobs, BigInt(footerSize), blobLimit, fileProperties);
}

function puffinFile(
  read: (offset: number, length: number) => Promise<Buffer>,
  blobs: PuffinBlobMetadata[],
  footerSize: bigint,
  blobLimit: number,
  fileProperties: Record<string, string> | undefined,
): PuffinFile {
  function checkedBlob(index: number): PuffinBlobMetadata {
    const blob = Number.isSafeInteger(index) ? blobs[index] : undefined;
    if (!blob) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown Puffin blob index ${index}`,
      );
    }
    return blob;
  }

  async function readBytes(blob: PuffinBlobMetadata): Promise<Buffer> {
    const codec = blob['compression-codec'];
    checkReadLimit(
      blob.length, storedPuffinLimit(blobLimit, !!codec), 'Puffin blob size',
      'bytes', 'puffinBlobBytes',
    );
    return decompressPuffin(
      await read(Number(blob.offset), Number(blob.length)),
      codec,
      blobLimit,
      'Puffin blob decoded size',
      'puffinBlobBytes',
    );
  }

  return {
    blobs: structuredClone(blobs),
    footerSize,
    ...(fileProperties && { properties: fileProperties }),
    async readBlob(index) {
      const blob = checkedBlob(index);
      const bytes = await readBytes(blob);
      if (blob.type === 'deletion-vector-v1') {
        decodeVector(bytes, blob, 'CORRUPT_DATA');
      }
      return bytes;
    },
    async readDeletionVector(index) {
      const blob = checkedBlob(index);
      if (blob.type !== 'deletion-vector-v1') {
        throw new IcebergError(
          'INVALID_ARGUMENT', 'Expected a deletion vector',
        );
      }
      return decodeVector(await readBytes(blob), blob, 'CORRUPT_DATA');
    },
  };
}
