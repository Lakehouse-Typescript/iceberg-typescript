import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { isAscii } from 'node:buffer';
import { littleEndian } from '../../format.js';
import {
  brotliDecompressSync,
  gunzipSync,
  zstdDecompressSync,
} from 'node:zlib';
import { geospatialType } from '../../../geospatial/index.js';
import { decodeHadoopLz4, lz4Block } from '../../../compression/lz4.js';
import { lzoBlock } from '../../../compression/lzo.js';
import { asLong, decimalParts } from '../../../metadata/index.js';
import type { Primitive } from '../../../metadata/index.js';
import type {
  CompressionCodec,
  Compressors,
  DecodedArray,
  ParquetType,
  SchemaElement,
} from '../../types.js';
import { decompressSnappy } from '../../../compression/snappy.js';
import { parquetDecimalReader, parquetDecimalScale } from './decimal.js';
import {
  binary,
  dateToTimestamp,
  decodeUtf8,
  floorDivide,
  formatUuid,
  int32,
  primitiveValue,
} from '../../../values/index.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';
export { parquetDecoderElement } from './element.js';
import {
  microsecondsPerMillisecond, nanosecondsPerMicrosecond,
  nanosecondsPerDay,
  nanosecondsPerMillisecond,
} from '../../../units/time.js';

const parquetFloat16FractionBits = 10;
const parquetFloat16FractionScale = 2 ** parquetFloat16FractionBits;
const parquetFloat16FractionMask = parquetFloat16FractionScale - 1;
const parquetFloat16SignMask = 1 << 15;
const parquetFloat16ExponentMask = (1 << 5) - 1;
const parquetFloat16ExponentBias = 15;
const parquetFloat16SmallestNormalExponent = 1 - parquetFloat16ExponentBias;
export const parquetCompressors: Compressors = {
  SNAPPY: (value, length) => decompressSnappy(value, length),
  GZIP: (value, length) =>
    gunzipSync(value, { maxOutputLength: Math.max(1, length) }),
  BROTLI: (value, length) =>
    brotliDecompressSync(value, { maxOutputLength: Math.max(1, length) }),
  ZSTD: (value, length) => {
    if (typeof zstdDecompressSync !== 'function') {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Zstandard Parquet requires Node.js 22.15 or later',
      );
    }
    return zstdDecompressSync(value, { maxOutputLength: Math.max(1, length) });
  },
  LZ4: decodeHadoopLz4,
  LZO: (value, length) =>
    lzoBlock(
      Buffer.from(value.buffer, value.byteOffset, value.byteLength),
      length,
    ),
  LZ4_RAW: (value, length) =>
    lz4Block(
      Buffer.from(value.buffer, value.byteOffset, value.byteLength),
      length,
    ),
};


export function parquetUtf8Value(value: unknown): string {
  return decodeUtf8(binary(value));
}

const maxShortUtf8PageBytes = 8 * bytesPerMebibyte;

function readShortUtf8Page(
  bytes: Uint8Array, view: DataView, count: number,
): string[] | undefined {
  let offset = 0;
  for (let index = 0; index < count; index++) {
    if (offset + 4 > bytes.length) {
      return;
    }
    const size = view.getUint32(offset, true);
    const start = offset + 4;
    const end = start + size;
    if (!size || size > 127 || end > bytes.length) {
      return;
    }
    const zero = bytes.indexOf(0, start);
    if (zero !== -1 && zero < end) {
      return;
    }
    offset = end;
  }
  if (offset !== bytes.length) {
    return;
  }
  // Each prefix decodes to one nonzero ASCII character and three NULs.
  const text = decodeUtf8(bytes);
  const values = new Array<string>(count);
  let start = 4;
  for (let index = 0; index < count - 1; index++) {
    const end = text.indexOf('\0', start) - 1;
    values[index] = text.slice(start, end);
    start = end + 4;
  }
  values[count - 1] = text.slice(start);
  return values;
}

function readPlainByteArrays(
  bytes: Uint8Array,
  count: number,
  utf8: boolean,
): DecodedArray | undefined {
  if (count > bytes.length / 4) {
    return;
  }
  const { buffer, byteOffset, byteLength } = bytes;
  const view = new DataView(buffer, byteOffset, byteLength);
  // ASCII values can share one decoded string for the whole page. Non-ASCII
  // values retain strict UTF-8 validation.
  const ascii =
    utf8 && isAscii(bytes)
      ? Buffer.from(
          buffer,
          byteOffset,
          byteLength,
        ).toString('latin1')
      : undefined;
  if (utf8 && ascii === undefined && count >= 512 &&
    byteLength <= maxShortUtf8PageBytes) {
    const page = readShortUtf8Page(bytes, view, count);
    if (page) {
      return page;
    }
  }
  const values = new Array<Uint8Array | string>(count);
  let offset = 0;
  for (let index = 0; index < count; index++) {
    if (offset + 4 > bytes.length) {
      return;
    }
    const size = view.getUint32(offset, true);
    offset += 4;
    if (size > bytes.length - offset) {
      return;
    }
    const end = offset + size;
    if (ascii !== undefined) {
      values[index] = ascii.slice(offset, end);
    } else {
      const value = new Uint8Array(
        buffer,
        byteOffset + offset,
        size,
      );
      values[index] = utf8 ? decodeUtf8(value) : value;
    }
    offset += size;
  }
  return offset === bytes.length ? values : undefined;
}

export function readParquetPlain(
  plain: Uint8Array,
  type: ParquetType,
  count: number,
  width?: number,
  utf8 = false,
): DecodedArray | undefined {
  const bytes = new Uint8Array(
    plain.buffer,
    plain.byteOffset,
    plain.byteLength,
  );
  if (type === 'BYTE_ARRAY') {
    return readPlainByteArrays(bytes, count, utf8);
  }
  if (type === 'FIXED_LEN_BYTE_ARRAY') {
    if (
      width === undefined ||
      !Number.isSafeInteger(width) ||
      width <= 0 ||
      count * width !== bytes.length
    ) {
      return;
    }
    const stride = width;
    return Array.from({ length: count }, (_, index) =>
      bytes.subarray(index * stride, (index + 1) * stride),
    );
  }
  if (type === 'INT96') {
    if (count * 12 !== bytes.length) {
      return;
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
    return Array.from({ length: count }, (_, index) => {
      const offset = index * 12;
      return (
        (BigInt(view.getInt32(offset + 8, true)) << 64n) |
        view.getBigUint64(offset, true)
      );
    });
  }
  if (type === 'BOOLEAN') {
    if (Math.ceil(count / 8) !== bytes.length) {
      return;
    }
    const values = new Array<boolean>(count);
    for (let index = 0; index < count; index++) {
      values[index] = ((requiredValue(
        bytes[index >>> 3],
        "readParquetPlain bytes byte",
      ) & (1 << (index & 7))) !== 0);
    }
    return values;
  }
  const stride = type === 'INT32' || type === 'FLOAT' ? 4 : 8;
  if (count * stride !== bytes.length) {
    return;
  }
  const aligned =
    littleEndian && bytes.byteOffset % stride === 0
      ? bytes
      : bytes.slice();
  if (!littleEndian) {
    const buffer = Buffer.from(aligned.buffer);
    if (stride === 4) {
      buffer.swap32();
    } else {
      buffer.swap64();
    }
  }
  switch (type) {
    case 'INT32':
      return new Int32Array(aligned.buffer, aligned.byteOffset, count);
    case 'INT64':
      return new BigInt64Array(aligned.buffer, aligned.byteOffset, count);
    case 'FLOAT':
      return new Float32Array(aligned.buffer, aligned.byteOffset, count);
    case 'DOUBLE':
      return new Float64Array(aligned.buffer, aligned.byteOffset, count);
  }
}

export function decompressParquetValues(
  bytes: Uint8Array,
  size: number,
  codec: CompressionCodec,
  compressors: Compressors,
): Uint8Array | undefined {
  const decode =
    compressors[codec] ?? (codec === 'SNAPPY' ? decompressSnappy : undefined);
  try {
    const plain = codec === 'UNCOMPRESSED' ? bytes : decode?.(bytes, size);
    return plain?.length === size ? plain : undefined;
  } catch (error) {
    if (error instanceof IcebergError) {
      throw error;
    }
    throw new IcebergError(
      'CORRUPT_DATA', 'Invalid compressed Parquet values', { cause: error },
    );
  }
}

export function parquetDecodedValueReader(
  element: SchemaElement,
): ((value: unknown) => unknown) | undefined {
  const { type, converted_type: converted, logical_type: logical } = element;
  if (!converted && type === 'INT96') {
    return (value) => {
      if (typeof value !== 'bigint') {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Expected a packed Parquet INT96 value',
        );
      }
      const days = (value >> 64n) - 2_440_588n;
      return days * nanosecondsPerDay + BigInt.asUintN(64, value);
    };
  }
  if (converted === 'INTERVAL') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet dictionary type ${converted}`,
    );
  }
  if (logical?.type === 'UUID') {
    return (value) => formatUuid(binary(value));
  }
  if (
    logical?.type === 'STRING' || logical?.type === 'JSON' ||
    converted === 'UTF8' || converted === 'JSON'
  ) {
    return parquetUtf8Value;
  }
  if (
    converted === 'UINT_32' ||
    (logical?.type === 'INTEGER' &&
      logical.bitWidth === 32 &&
      !logical.isSigned)
  ) {
    return (value) => {
      if (typeof value !== 'number') {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Expected a Parquet UINT32 value',
        );
      }
      return value >>> 0;
    };
  }
  if (
    converted === 'UINT_64' ||
    (logical?.type === 'INTEGER' &&
      logical.bitWidth === 64 &&
      !logical.isSigned)
  ) {
    return (value) => {
      if (typeof value !== 'bigint') {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Expected a Parquet UINT64 value',
        );
      }
      return BigInt.asUintN(64, value);
    };
  }
  if (logical?.type === 'FLOAT16') {
    return (value) => {
      const bytes = binary(value);
      if (bytes.length !== 2) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet FLOAT16 value',
        );
      }
      const bits = new DataView(
        bytes.buffer,
        bytes.byteOffset,
        bytes.byteLength,
      ).getUint16(0, true);
      const sign = bits & parquetFloat16SignMask ? -1 : 1;
      const exponent =
        (bits >>> parquetFloat16FractionBits) & parquetFloat16ExponentMask;
      const fraction =
        (bits & parquetFloat16FractionMask) / parquetFloat16FractionScale;
      if (exponent === parquetFloat16ExponentMask) {
        return fraction ? NaN : sign * Infinity;
      }
      if (exponent === 0) {
        return sign * fraction * 2 ** parquetFloat16SmallestNormalExponent;
      }
      return sign * (1 + fraction) *
        2 ** (exponent - parquetFloat16ExponentBias);
    };
  }
}

export function parquetPrimitiveReader(
  element: SchemaElement,
  target: Exclude<Primitive, 'variant'>,
  unscaled = false,
): (value: unknown) => unknown {
  let decode: ((value: unknown) => unknown) | undefined;
  return (value) =>
    value == null
      ? null
      : (decode ??= parquetPrimitiveDecoder(element, target, unscaled))(value);
}

function parquetTemporalDecoder(
  element: SchemaElement,
  target: Exclude<Primitive, 'variant'>,
): ((value: unknown) => unknown) | undefined {
  const { logical_type: logical, converted_type: converted } = element;
  if (
    (target === 'timestamp' || target === 'timestamp_ns') &&
    (logical?.type === 'DATE' || converted === 'DATE')
  ) {
    return (value) => dateToTimestamp(int32(value, 'Parquet date'), target);
  }
  if (element.type === 'INT96' && target.startsWith('timestamp')) {
    const nanos = target.endsWith('_ns');
    return (value) => {
      if (typeof value !== 'bigint') {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Expected a Parquet INT96 timestamp',
        );
      }
      return asLong(
        nanos ? value : floorDivide(value, nanosecondsPerMicrosecond),
        target,
      );
    };
  }
  let timestampUnit: import('../../types.js').TimeUnit | undefined;
  if (logical?.type === 'TIMESTAMP') {
    timestampUnit = logical.unit;
  } else if (converted === 'TIMESTAMP_MICROS') {
    timestampUnit = 'MICROS';
  } else if (converted === 'TIMESTAMP_MILLIS') {
    timestampUnit = 'MILLIS';
  } else {
    timestampUnit = undefined;
  }
  if (target.startsWith('timestamp') && timestampUnit) {
    const nanos = target.endsWith('_ns');
    return (value) => {
      const raw = asLong(value, target);
      if (timestampUnit === 'MILLIS') {
        return asLong(
          raw * (nanos
            ? nanosecondsPerMillisecond
            : microsecondsPerMillisecond),
          target,
        );
      }
      if (timestampUnit === 'MICROS' && nanos) {
        return asLong(raw * nanosecondsPerMicrosecond, target);
      }
      if (timestampUnit === 'NANOS' && !nanos) {
        return floorDivide(raw, nanosecondsPerMicrosecond);
      }
      return raw;
    };
  }
  if (
    target === 'time' &&
    (logical?.type === 'TIME'
      ? logical.unit === 'MILLIS'
      : converted === 'TIME_MILLIS')
  ) {
    return (value) =>
      primitiveValue(
        'time',
        asLong(value, 'Parquet TIME_MILLIS') * microsecondsPerMillisecond,
      );
  }
}

function parquetPrimitiveDecoder(
  element: SchemaElement,
  target: Exclude<Primitive, 'variant'>,
  unscaled: boolean,
): (value: unknown) => unknown {
  const logical = element.logical_type;
  const geospatial = geospatialType(target);
  if (geospatial) {
    if (
      element.type !== 'BYTE_ARRAY' ||
      (logical && logical.type !== geospatial.type)
    ) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Incompatible Parquet ${geospatial.type} column ${element.name}`,
      );
    }
    return binary;
  }
  const decimal = decimalParts(target);
  const converted = element.converted_type;
  if (decimal) {
    const [precision, targetScale] = decimal;
    const scale = parquetDecimalScale(element);
    if (targetScale < 0 || scale !== targetScale) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Incompatible Parquet decimal',
      );
    }
    return parquetDecimalReader(target, precision, targetScale, unscaled);
  }
  const temporal = parquetTemporalDecoder(element, target);
  if (temporal) {
    return temporal;
  }
  if (
    target === 'uuid' &&
    !logical &&
    !converted &&
    element.type === 'FIXED_LEN_BYTE_ARRAY' &&
    element.type_length === 16
  ) {
    return (value) => formatUuid(binary(value));
  }
  if (target === 'string') {
    const read = (value: unknown) =>
      value instanceof Uint8Array
        ? decodeUtf8(value)
        : primitiveValue(target, value);
    // The Parquet parser has already validated UTF-8 for annotated string
    // values.
    return logical?.type === 'STRING' || converted === 'UTF8'
      ? (value) => (typeof value === 'string' ? value : read(value))
      : read;
  }
  if (target === 'binary') {
    return (value) =>
      typeof value === 'string'
        ? Buffer.from(value)
        : primitiveValue(target, value);
  }
  return (value) => primitiveValue(target, value);
}
