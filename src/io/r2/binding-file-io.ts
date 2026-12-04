import { IcebergError } from '../../errors.js';
import { checkedRangeReader } from '../files/file-io.js';
import type { WritableFileIO } from '../files/file-io.js';

interface R2File {
  readonly size: number;
  readonly version?: string;
  readonly etag?: string;
  readonly uploaded?: Date;
}

interface R2Body extends R2File {
  readonly range?: { offset?: number; length?: number };
  arrayBuffer(): Promise<ArrayBuffer>;
}

export interface R2BucketBinding {
  head(key: string): Promise<R2File | null>;
  get(
    key: string,
    options?: { range: { offset: number; length: number } },
  ): Promise<R2Body | null>;
  put(
    key: string,
    value: ArrayBuffer,
    options: { onlyIf: Headers },
  ): Promise<R2File | null>;
  delete(key: string): Promise<void>;
}

function r2Size(file: R2File): bigint {
  if (!Number.isSafeInteger(file.size) || file.size < 0) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'R2 returned an invalid object size',
    );
  }
  return BigInt(file.size);
}

function r2RangeReader(
  bucket: R2BucketBinding,
  key: (location: string) => string,
): NonNullable<WritableFileIO['readRange']> {
  return checkedRangeReader(
    async (location, offset, length, expectedSize, signal) => {
      signal?.throwIfAborted();
      const name = key(location);
      if (
        offset < 0n ||
        !Number.isSafeInteger(length) ||
        length < 0 ||
        offset + BigInt(length) > BigInt(Number.MAX_SAFE_INTEGER)
      ) {
        throw new IcebergError('INVALID_ARGUMENT', 'Invalid R2 byte range');
      }
      if (length === 0) {
        return new Uint8Array(0);
      }
      const start = Number(offset);
      const object = await bucket.get(name, {
        range: { offset: start, length },
      });
      signal?.throwIfAborted();
      if (!object) {
        throw new IcebergError('FILE_NOT_FOUND', 'R2 object does not exist');
      }
      const total = r2Size(object);
      if (expectedSize !== undefined && total !== expectedSize) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Unexpected length for R2 data file',
        );
      }
      if (object.range?.offset !== start || object.range.length !== length) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'R2 returned an unexpected byte range',
        );
      }
      const bytes = new Uint8Array(await object.arrayBuffer());
      signal?.throwIfAborted();
      if (bytes.byteLength !== length) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'R2 returned an unexpected byte count',
        );
      }
      return bytes;
    },
  );
}

export function createR2BindingFileIO(
  bucket: R2BucketBinding,
  prefix: string,
): WritableFileIO {
  if (
    !/^(?:s3[an]?|r2):\/\/[a-z0-9][a-z0-9._-]*\/(?:[^\r\n?#]*\/)?$/i.test(
      prefix,
    )
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Expected an R2 mount prefix ending in a slash',
    );
  }

  function key(location: string): string {
    const value = location.startsWith(prefix)
      ? location.slice(prefix.length)
      : '';
    if (!value || /[\r\n?#]/.test(value)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Location is outside the R2 mount',
      );
    }
    return value;
  }

  return {
    async read(location, signal) {
      signal?.throwIfAborted();
      const object = await bucket.get(key(location));
      signal?.throwIfAborted();
      if (!object) {
        throw new IcebergError('FILE_NOT_FOUND', 'R2 object does not exist');
      }
      const expected = r2Size(object);
      const bytes = new Uint8Array(await object.arrayBuffer());
      signal?.throwIfAborted();
      if (BigInt(bytes.byteLength) !== expected) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'R2 returned an unexpected byte count',
        );
      }
      return bytes;
    },
    async size(location, signal) {
      signal?.throwIfAborted();
      const object = await bucket.head(key(location));
      signal?.throwIfAborted();
      if (!object) {
        throw new IcebergError('FILE_NOT_FOUND', 'R2 object does not exist');
      }
      return r2Size(object);
    },
    async getFileVersion(location, signal) {
      signal?.throwIfAborted();
      const object = await bucket.head(key(location));
      signal?.throwIfAborted();
      if (!object) {
        return undefined;
      }
      const version = object.version ?? object.etag;
      const lastModifiedMs = object.uploaded?.getTime();
      if (
        typeof version !== 'string' || !version ||
        typeof lastModifiedMs !== 'number' || !Number.isFinite(lastModifiedMs)
      ) {
        return undefined;
      }
      return { version, lastModifiedMs };
    },
    readRange: r2RangeReader(bucket, key),
    async write(location, bytes, signal) {
      signal?.throwIfAborted();
      const body =
        bytes.buffer instanceof ArrayBuffer &&
        bytes.byteOffset === 0 &&
        bytes.byteLength === bytes.buffer.byteLength
          ? bytes.buffer
          : Uint8Array.from(bytes).buffer;
      const result = await bucket.put(key(location), body, {
        onlyIf: new Headers({ 'if-none-match': '*' }),
      });
      if (!result) {
        throw new IcebergError(
          'FILE_ALREADY_EXISTS',
          'R2 object already exists',
        );
      }
    },
    delete(location) {
      return bucket.delete(key(location));
    },
  };
}
