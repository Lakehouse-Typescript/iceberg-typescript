import { endianness } from 'node:os';
import {
  INT_MAX,
  stringValues as enumNames,
} from '../metadata/schema/values.js';
import { cipherOverhead } from '../encryption/framing.js';
import { bytesPerMebibyte } from '../units/bytes.js';

export const littleEndian = endianness() === 'LE';
export const parquetMagic = 'PAR1';
export const encryptedParquetMagic = 'PARE';
export const plainMagic = Buffer.from(parquetMagic);
export const encryptedMagic = Buffer.from(encryptedParquetMagic);
export const parquetMagicLE = plainMagic.readUInt32LE(0);

export function hasPlainParquetMagic(bytes: Uint8Array): boolean {
  return plainMagic.every((byte, index) => bytes[index] === byte);
}

function namesById<Name extends string>(
  ids: Record<Name, number>,
): readonly Name[] {
  return Object.keys(ids)
    .filter((name): name is Name => Object.hasOwn(ids, name))
    .sort((left, right) => ids[left] - ids[right]);
}

export const parquetGcmModuleOverhead = 4 + cipherOverhead;

export const maxParquetPageField = INT_MAX;
export const maxParquetFooterBytes = INT_MAX;
export const defaultParquetFooterBytes = 256 * bytesPerMebibyte;
export const maxDecodedPageBytes = 256 * bytesPerMebibyte;
export const defaultParquetPageValues = 16 * 1024 * 1024;

export const parquetTypes = enumNames(
  'BOOLEAN',
  'INT32',
  'INT64',
  'INT96',
  'FLOAT',
  'DOUBLE',
  'BYTE_ARRAY',
  'FIXED_LEN_BYTE_ARRAY',
);
export const parquetRepetitions = enumNames('REQUIRED', 'OPTIONAL', 'REPEATED');
export const parquetConvertedTypes = enumNames(
  'UTF8',
  'MAP',
  'MAP_KEY_VALUE',
  'LIST',
  'ENUM',
  'DECIMAL',
  'DATE',
  'TIME_MILLIS',
  'TIME_MICROS',
  'TIMESTAMP_MILLIS',
  'TIMESTAMP_MICROS',
  'UINT_8',
  'UINT_16',
  'UINT_32',
  'UINT_64',
  'INT_8',
  'INT_16',
  'INT_32',
  'INT_64',
  'JSON',
  'BSON',
  'INTERVAL',
);
export const parquetCodecs = enumNames(
  'UNCOMPRESSED',
  'SNAPPY',
  'GZIP',
  'LZO',
  'BROTLI',
  'LZ4',
  'ZSTD',
  'LZ4_RAW',
);
export const parquetPageTypeId = Object.freeze({
  DATA_PAGE: 0,
  INDEX_PAGE: 1,
  DICTIONARY_PAGE: 2,
  DATA_PAGE_V2: 3,
});
export type ParquetPageType = keyof typeof parquetPageTypeId;
export const parquetPageTypes = namesById(parquetPageTypeId);
export const parquetOrders = enumNames('UNORDERED', 'ASCENDING', 'DESCENDING');
// Parquet Thrift uses the positions in this list as wire IDs.
export { geographyAlgorithms as parquetEdges }
  from '../geospatial/index.js';

export const parquetEncodingId = Object.freeze({
  PLAIN: 0,
  GROUP_VAR_INT: 1,
  PLAIN_DICTIONARY: 2,
  RLE: 3,
  BIT_PACKED: 4,
  DELTA_BINARY_PACKED: 5,
  DELTA_LENGTH_BYTE_ARRAY: 6,
  DELTA_BYTE_ARRAY: 7,
  RLE_DICTIONARY: 8,
  BYTE_STREAM_SPLIT: 9,
  ALP: 10,
});

export const parquetEncodings = namesById(parquetEncodingId);

const decodedPrimitiveTypes = Object.freeze({
  BYTE_ARRAY: 'binary',
  BOOLEAN: 'boolean',
  DOUBLE: 'double',
  FLOAT: 'float',
  INT32: 'int',
  INT64: 'long',
});

export type DecodedPrimitive =
  (typeof decodedPrimitiveTypes)[keyof typeof decodedPrimitiveTypes];

const decodedPrimitives: Partial<
  Record<(typeof parquetTypes)[number], DecodedPrimitive>
> = decodedPrimitiveTypes;

export function parquetDecodedPrimitive(
  type: (typeof parquetTypes)[number],
): DecodedPrimitive | undefined {
  return decodedPrimitives[type];
}
