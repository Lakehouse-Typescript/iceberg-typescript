import { parquetDecimalScale } from '../values/decimal.js';
import {
  BloomFilterAlgorithmField,
  BloomFilterCompressionField,
  BloomFilterHashField,
  BloomFilterHeaderField,
} from '../../thrift-fields.js';
import { bloomEpochDay } from '../../../values/temporal.js';
import { bloomInteger } from '../../../values/conversion.js';
import { parquetGcmModuleOverhead } from '../../format.js';
import { IcebergError } from '../../../errors.js';
import type { ColumnMetaData, RowGroup, SchemaElement } from '../../types.js';
import {
  containsParquetBloomHash, parquetBloomHash,
} from '../../bloom-hash.js';
import { readCompactStruct, wireStruct } from '../../thrift.js';
import type { WireStruct } from '../../thrift.js';
import type { BufferRangeFile } from '../../../io/files/file-io.js';
import { decimalParts, fixedSize } from '../../../metadata/schema/schema.js';
import type { Primitive } from '../../../metadata/index.js';
import { binary, decimalValue, signedBytes, uuidBytes }
  from '../../../values/index.js';
import {
  microsecondsPerMillisecond,
  nanosecondsPerMicrosecond,
  nanosecondsPerMillisecond,
} from '../../../units/time.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

export type ParquetBloomReader = (
  group: RowGroup,
  rowGroup: number,
  column: number,
) => Promise<Uint32Array | undefined>;
type OpenBloomModule = (bytes: Buffer, header: boolean) => Buffer;

const blockSize = 32;
const headerLimit = 256;
const bitsetLimit = 128 * bytesPerMebibyte;

function supportedUnion(value: unknown, member: keyof WireStruct): boolean {
  const union = wireStruct(value);
  if (
    !union ||
    Object.keys(union).length !== 1 ||
    !(member in union)
  ) {
    return false;
  }
  const item = union[member];
  return (
    !!item &&
    typeof item === 'object' &&
    !ArrayBuffer.isView(item) &&
    Object.keys(item).length === 0
  );
}

function parquetBloomHeader(
  bytes: Buffer,
): { size: number; length: number } | undefined {
  const reader = {
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    offset: 0,
  };
  const {
    [BloomFilterHeaderField.numBytes]: size,
    [BloomFilterHeaderField.algorithm]: algorithm,
    [BloomFilterHeaderField.hash]: hash,
    [BloomFilterHeaderField.compression]: compression,
  } = readCompactStruct(reader);
  if (
    typeof size !== 'number' ||
    !Number.isSafeInteger(size) ||
    size < blockSize ||
    size > bitsetLimit ||
    size % blockSize ||
    !supportedUnion(algorithm, BloomFilterAlgorithmField.block) ||
    !supportedUnion(hash, BloomFilterHashField.xxhash) ||
    !supportedUnion(compression, BloomFilterCompressionField.uncompressed)
  ) {
    return;
  }
  return { size, length: reader.offset };
}

export function plaintextParquetBloomModules(
  file: Buffer,
  column: ColumnMetaData,
  footerOffset: number,
): { header: Buffer; bitset: Buffer } | undefined {
  const offset = column.bloom_filter_offset;
  if (
    typeof offset !== 'bigint' ||
    offset < 4n ||
    offset >= BigInt(footerOffset)
  ) {
    return;
  }
  const start = Number(offset);
  try {
    const info = parquetBloomHeader(
      file.subarray(start, Math.min(footerOffset, start + headerLimit)),
    );
    if (!info) {
      return;
    }
    const body = start + info.length;
    const end = body + info.size;
    if (
      end > footerOffset ||
      (column.bloom_filter_length !== undefined &&
        end - start !== column.bloom_filter_length)
    ) {
      return;
    }
    return {
      header: file.subarray(start, body),
      bitset: file.subarray(body, end),
    };
  } catch {
    // An unrecognized optional index can be omitted from the sealed file.
  }
}

function readBloomHeader(
  input: Buffer,
  overhead: number,
  open: OpenBloomModule | undefined,
): { size: number; bitsetOffset: number } | undefined {
  if (open && input.length < 4) {
    return;
  }
  const headerSize = open
    ? 4 + input.readUInt32LE(0)
    : Math.min(input.length, headerLimit);
  if (
    headerSize > input.length ||
    headerSize > headerLimit + overhead ||
    (open && headerSize <= overhead)
  ) {
    return;
  }
  const prefix = input.subarray(0, headerSize);
  const plain = open ? open(prefix, true) : prefix;
  const info = parquetBloomHeader(plain);
  if (
    !info ||
    (open && plain.subarray(info.length).some((byte) => byte !== 0))
  ) {
    return;
  }
  const bitsetOffset = open ? headerSize : info.length;
  return { size: info.size, bitsetOffset };
}

export async function readParquetBloom(
  file: BufferRangeFile,
  column: ColumnMetaData,
  footerOffset: number,
  open?: OpenBloomModule,
): Promise<Uint32Array | undefined> {
  const offset = column.bloom_filter_offset;
  const length = column.bloom_filter_length;
  if (
    typeof offset !== 'bigint' ||
    offset < 4n ||
    offset >= BigInt(footerOffset)
  ) {
    return;
  }
  const start = Number(offset);
  const available = footerOffset - start;
  const overhead = open ? parquetGcmModuleOverhead : 0;
  if (
    length !== undefined &&
    (!Number.isSafeInteger(length) ||
      length < blockSize ||
      length > available ||
      length > bitsetLimit + headerLimit + overhead * 2)
  ) {
    return;
  }
  // Old metadata stores only an offset. Read enough for the header and use its
  // bitset size.
  const input = await file.read(
    start,
    length ?? Math.min(headerLimit + overhead, available),
  );
  const header = readBloomHeader(input, overhead, open);
  if (!header) {
    return;
  }
  const { size, bitsetOffset } = header;
  const end = bitsetOffset + size + overhead;
  if (end > available || (length !== undefined && end !== length)) {
    return;
  }
  const bytes =
    end <= input.length
      ? input.subarray(bitsetOffset, end)
      : await file.read(start + bitsetOffset, size + overhead);
  const bitset = open ? open(bytes, false) : bytes;
  if (bitset.length !== size) {
    return;
  }
  const words = new Uint32Array(bitset.length / 4);
  for (let i = 0; i < words.length; i++) {
    words[i] = bitset.readUInt32LE(i * 4);
  }
  return words;
}

function timestampInteger(
  element: SchemaElement,
  field: Primitive,
  type: Primitive,
  value: unknown,
): bigint | undefined {
  if (field !== type || typeof value !== 'bigint') {
    return;
  }
  const logical = element.logical_type;
  let unit: import('../../types.js').TimeUnit | undefined;
  if (logical?.type === 'TIMESTAMP') {
    unit = logical.unit;
  } else if (element.converted_type === 'TIMESTAMP_MILLIS') {
    unit = 'MILLIS';
  } else if (element.converted_type === 'TIMESTAMP_MICROS') {
    unit = 'MICROS';
  } else {
    unit = undefined;
  }
  if (!unit || (unit === 'NANOS' && !type.endsWith('_ns'))) {
    return;
  }
  let factor: bigint;
  if (unit === 'MILLIS') {
    if (type.endsWith('_ns')) {
      factor = nanosecondsPerMillisecond;
    } else {
      factor = microsecondsPerMillisecond;
    }
  } else if (unit === 'MICROS' && type.endsWith('_ns')) {
    factor = nanosecondsPerMicrosecond;
  } else {
    factor = 1n;
  }
  if (value % factor === 0n) {
    return value / factor;
  }
}

function integerBytes(value: bigint, physical: 'INT32' | 'INT64'): Buffer {
  const bytes = Buffer.allocUnsafe(physical === 'INT32' ? 4 : 8);
  if (physical === 'INT32') {
    bytes.writeInt32LE(Number(value));
  } else {
    bytes.writeBigInt64LE(value);
  }
  return bytes;
}

export function parquetBloomValue(
  element: SchemaElement,
  value: unknown,
): Buffer {
  const physical = element.type;
  switch (physical) {
    case 'BOOLEAN':
      if (typeof value === 'boolean') {
        return Buffer.of(value ? 1 : 0);
      }
      break;
    case 'INT32':
    case 'INT64':
      if (
        typeof value === 'bigint' ||
        (typeof value === 'number' && Number.isSafeInteger(value))
      ) {
        return integerBytes(BigInt(value), physical);
      }
      break;
    case 'FLOAT':
    case 'DOUBLE':
      if (typeof value === 'number') {
        const bytes = Buffer.allocUnsafe(physical === 'FLOAT' ? 4 : 8);
        if (physical === 'FLOAT') {
          bytes.writeFloatLE(value);
        } else {
          bytes.writeDoubleLE(value);
        }
        return bytes;
      }
      break;
    case 'BYTE_ARRAY':
      return typeof value === 'string'
        ? Buffer.from(value)
        : Buffer.from(binary(value));
    case 'FIXED_LEN_BYTE_ARRAY': {
      const width = element.type_length;
      if (
        (element.logical_type?.type === 'DECIMAL' ||
          element.converted_type === 'DECIMAL') &&
        typeof value === 'bigint' &&
        width
      ) {
        return signedBytes(value, width);
      }
      const bytes = binary(value);
      if (bytes.length === width) {
        return Buffer.from(bytes);
      }
      break;
    }
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Invalid Parquet Bloom value for ${element.name}`,
  );
}

type BloomProbe = (type: Primitive, value: unknown) => Buffer[] | undefined;

function integerProbe(
  element: SchemaElement,
  field: Primitive,
  physical: 'INT32' | 'INT64',
): BloomProbe | undefined {
  const { logical_type: logical, converted_type: converted } = element;
  let raw: (type: Primitive, value: unknown) => bigint | undefined;
  if (
    physical === 'INT32' &&
    (logical?.type === 'DATE' || converted === 'DATE')
  ) {
    raw = bloomEpochDay;
  } else if (field.startsWith('timestamp') && physical === 'INT64') {
    raw = (type, value) => timestampInteger(element, field, type, value);
  } else if (
    field === 'int' ||
    field === 'long' ||
    (field === 'time' && physical === 'INT64')
  ) {
    raw = (_, value) => bloomInteger(value);
  } else {
    return;
  }
  return (type, literal) => {
    const value = raw(type, literal);
    return value === undefined
      ? undefined
      : [parquetBloomValue(element, value)];
  };
}

function decimalProbe(
  element: SchemaElement,
  field: Primitive,
  decimal: NonNullable<ReturnType<typeof decimalParts>>,
): BloomProbe | undefined {
  const physical = element.type;
  if (parquetDecimalScale(element) !== decimal[1]) {
    return;
  }
  if (
    physical === 'INT32' ||
    physical === 'INT64' ||
    (physical === 'FIXED_LEN_BYTE_ARRAY' && element.type_length)
  ) {
    return (_, value) => [
      parquetBloomValue(element, decimalValue(field, value)),
    ];
  }
  // A variable-width physical decimal can have different sign extensions for
  // the same value.
}

export function parquetBloomProbe(
  element: SchemaElement,
  field: Primitive,
): BloomProbe | undefined {
  const physical = element.type;
  const logical = element.logical_type;
  const converted = element.converted_type;
  if (
    (logical?.type === 'INTEGER' && !logical.isSigned) ||
    converted?.startsWith('UINT_')
  ) {
    return;
  }
  const decimal = decimalParts(field);
  if (decimal) {
    return decimalProbe(element, field, decimal);
  }
  if (physical === 'INT32' || physical === 'INT64') {
    return integerProbe(element, field, physical);
  }
  if (physical === 'FLOAT' || physical === 'DOUBLE') {
    if (field !== 'double' && (field !== 'float' || physical !== 'FLOAT')) {
      return;
    }
    return (_, value) => {
      if (typeof value !== 'number' || Number.isNaN(value)) {
        return;
      }
      // Some writers hash a canonical zero while preserving signed zeros in the
      // data.
      return value === 0
        ? [parquetBloomValue(element, 0), parquetBloomValue(element, -0)]
        : [parquetBloomValue(element, value)];
    };
  }
  if (physical !== 'BYTE_ARRAY' && physical !== 'FIXED_LEN_BYTE_ARRAY') {
    return;
  }
  if (field === 'uuid') {
    return (_, value) => [parquetBloomValue(element, uuidBytes(value))];
  }
  if (field === 'string') {
    return (_, value) =>
      physical === 'BYTE_ARRAY' && typeof value === 'string'
        ? [parquetBloomValue(element, value)]
        : undefined;
  }
  if (field === 'binary' || fixedSize(field)) {
    return (_, value) => [parquetBloomValue(element, value)];
  }
}

export function mightContainParquetValue(
  bitset: Uint32Array,
  probe: NonNullable<ReturnType<typeof parquetBloomProbe>>,
  type: Primitive,
  value: unknown,
): boolean {
  try {
    const encoded = probe(type, value);
    return (
      !encoded ||
      encoded.some((bytes) =>
        containsParquetBloomHash(bitset, parquetBloomHash(bytes)),
      )
    );
  } catch {
    return true;
  }
}
