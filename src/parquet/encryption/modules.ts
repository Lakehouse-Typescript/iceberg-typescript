import { DataPageHeaderV2Field, PageHeaderField } from '../thrift-fields.js';
import type { ColumnMetaData } from '../types.js';
import {
  defaultParquetFooterBytes, parquetGcmModuleOverhead, parquetPageTypeId,
} from '../format.js';
import { createDecipheriv } from 'node:crypto';
import { openBlock, sealBlock } from '../../encryption/keys.js';
import { IcebergError } from '../../errors.js';
import { checkReadLimit } from '../../io/read/limits.js';
import { wireStruct, type WireStruct } from '../thrift.js';

export const enum Module {
  Footer = 0,
  Data = 2,
  Dictionary = 3,
  DataHeader = 4,
  DictionaryHeader = 5,
  ColumnIndex = 6,
  OffsetIndex = 7,
  BloomHeader = 8,
  BloomBitset = 9,
}
export { plainMagic, encryptedMagic } from '../format.js';
export const maxModuleCount = 32768;

export { ParquetEncryptionSizeError } from '../../error-definitions.js';

export interface CryptoContext {
  key: Uint8Array;
  aad: Buffer;
  location: string;
}

export function moduleAAD(
  context: CryptoContext,
  ...position:
    | [type: Module.Footer]
    | [
        type: Exclude<Module, Module.Footer>,
        rowGroup: number,
        column: number,
        page?: number | undefined,
      ]
): Buffer {
  const [type, , , page] = position;
  const suffix = Buffer.allocUnsafe(
    (() => {
      if (position.length === 1) {
        return 1;
      }
      if (page === undefined) {
        return 5;
      }
      return 7;
    })(),
  );
  suffix[0] = type;
  if (position.length !== 1) {
    suffix.writeInt16LE(position[1], 1);
    suffix.writeInt16LE(position[2], 3);
    if (page !== undefined) {
      suffix.writeInt16LE(page, 5);
    }
  }
  return Buffer.concat([context.aad, suffix]);
}

export function frame(
  input: Uint8Array,
  context: CryptoContext,
  aad: Uint8Array,
): Buffer {
  const ciphertext = sealBlock(input, context.key, aad);
  const length = Buffer.allocUnsafe(4);
  length.writeUInt32LE(ciphertext.length);
  return Buffer.concat([length, ciphertext]);
}

export function unframe(
  input: Buffer,
  context: CryptoContext,
  aad: Uint8Array,
): Buffer {
  if (
    input.length < parquetGcmModuleOverhead ||
    input.readUInt32LE(0) !== input.length - 4
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid encrypted Parquet module in ${context.location}`,
    );
  }
  return openBlock(input.subarray(4), context.key, aad, context.location);
}

export function openCtrPage(input: Buffer, context: CryptoContext): Buffer {
  // The length includes the 12-byte nonce. The IV ends in the big-endian
  // counter 1.
  if (input.length < 16 || input.readUInt32LE(0) !== input.length - 4) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid Parquet CTR page in ${context.location}`,
    );
  }
  const iv = Buffer.alloc(16);
  input.copy(iv, 0, 4, 16);
  iv[15] = 1;
  const cipher = createDecipheriv(
    `aes-${context.key.byteLength * 8}-ctr`,
    context.key,
    iv,
  );
  return Buffer.concat([cipher.update(input.subarray(16)), cipher.final()]);
}

export function reader(bytes: Uint8Array) {
  return {
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    offset: 0,
  };
}

export function trailer(length: number, magic: Buffer): Buffer {
  const tail = Buffer.allocUnsafe(8);
  tail.writeUInt32LE(length, 0);
  magic.copy(tail, 4);
  return tail;
}

export function footerStart(
  tail: Buffer,
  size: number,
  magic: Buffer,
  maxFooterBytes = defaultParquetFooterBytes,
): number {
  if (tail.length !== 8 || !tail.subarray(4).equals(magic)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet footer magic');
  }
  const length = tail.readUInt32LE(0);
  if (length === 0 || length > size - 12) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet footer length');
  }
  checkReadLimit(
    length, maxFooterBytes, 'Parquet footer', 'bytes', 'parquetFooterBytes',
  );
  return size - 8 - length;
}

export function chunkRange(column: ColumnMetaData, footer: number) {
  const dictionary = column.dictionary_page_offset ?? 0n;
  const start = dictionary > 0n ? dictionary : column.data_page_offset;
  const end = start + column.total_compressed_size;
  if (
    start < 4n ||
    end > BigInt(footer) ||
    column.data_page_offset < start ||
    column.data_page_offset >= end
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet column range');
  }
  return {
    start: Number(start),
    size: Number(end - start),
    dictionary: dictionary > 0n,
  };
}

export function pageLayout(
  header: WireStruct,
  dictionary: boolean,
  pageLength: number,
): { levels: number; size: number } {
  const type = header[PageHeaderField.type];
  if (
    dictionary
      ? type !== parquetPageTypeId.DICTIONARY_PAGE
      : type !== parquetPageTypeId.DATA_PAGE &&
        type !== parquetPageTypeId.DATA_PAGE_V2
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Unexpected Parquet page type');
  }
  const size = header[PageHeaderField.compressedPageSize];
  let levels = 0;
  if (type === parquetPageTypeId.DATA_PAGE_V2) {
    const v2 = wireStruct(header[PageHeaderField.dataPageHeaderV2]);
    const definition = v2?.[DataPageHeaderV2Field.definitionLevelsByteLength];
    const repetition = v2?.[DataPageHeaderV2Field.repetitionLevelsByteLength];
    if (
      typeof definition !== 'number' ||
      typeof repetition !== 'number' ||
      !Number.isSafeInteger(definition) ||
      !Number.isSafeInteger(repetition) ||
      definition < 0 ||
      repetition < 0
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet page size');
    }
    levels = definition + repetition;
  }
  if (
    typeof size !== 'number' ||
    !Number.isSafeInteger(size) ||
    size < 0 ||
    size > pageLength ||
    !Number.isSafeInteger(levels) ||
    levels > size
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet page size');
  }
  return { levels, size };
}
