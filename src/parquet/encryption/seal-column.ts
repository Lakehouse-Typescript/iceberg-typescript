import {
  OffsetIndexField,
  PageHeaderField,
  PageLocationField,
} from '../thrift-fields.js';
import { crc32 } from 'node:zlib';
import { IcebergError } from '../../errors.js';
import { maxParquetPageField, parquetGcmModuleOverhead } from '../format.js';
import {
  compactStruct,
  readCompactStruct,
  wireList,
  wireStruct,
} from '../thrift.js';
import {
  frame,
  maxModuleCount,
  Module,
  moduleAAD,
  pageLayout,
  ParquetEncryptionSizeError,
  reader,
} from './modules.js';
import type { CryptoContext } from './modules.js';

interface SealedPage {
  originalOffset: number;
  originalSize: number;
  offset: number;
  size: number;
}

export function sealColumn(
  input: Buffer,
  context: CryptoContext,
  rowGroup: number,
  column: number,
  hasDictionary: boolean,
  trackPages: boolean,
) {
  const source = reader(input);
  const parts: Uint8Array[] = [];
  let uncompressedSize = 0;
  let dataOffset = 0;
  let page = 0;
  let offset = 0;
  const pages: SealedPage[] = [];
  while (source.offset < input.length) {
    const originalOffset = source.offset;
    const dictionary = originalOffset === 0 && hasDictionary;
    if (!dictionary && page === maxModuleCount) {
      throw new ParquetEncryptionSizeError(
        'Too many data pages in an encrypted Parquet column chunk',
      );
    }
    const ordinal = dictionary ? undefined : page++;
    const header = readCompactStruct(source);
    const { levels, size } = pageLayout(
      header,
      dictionary,
      input.length - source.offset,
    );
    const uncompressed = header[PageHeaderField.uncompressedPageSize];
    if (
      typeof uncompressed !== 'number' ||
      !Number.isSafeInteger(uncompressed) ||
      uncompressed < 0
    ) {
      throw new IcebergError('INTERNAL_ERROR', 'Invalid Parquet page size');
    }
    const levelBytes = input.subarray(source.offset, source.offset + levels);
    const body = input.subarray(source.offset + levels, source.offset + size);
    const bodyAAD = moduleAAD(
      context,
      dictionary ? Module.Dictionary : Module.Data,
      rowGroup,
      column,
      ordinal,
    );
    const storedSize = size + parquetGcmModuleOverhead;
    if (storedSize > maxParquetPageField) {
      throw new ParquetEncryptionSizeError(
        'Encrypted Parquet page body exceeds the signed 32-bit byte limit',
      );
    }
    const ciphertext = frame(body, context, bodyAAD);
    header[PageHeaderField.compressedPageSize] = storedSize;
    if (levels > 0 || header[PageHeaderField.crc] !== undefined) {
      header[PageHeaderField.crc] = crc32(ciphertext, crc32(levelBytes)) | 0;
    }
    const aad = moduleAAD(
      context,
      dictionary ? Module.DictionaryHeader : Module.DataHeader,
      rowGroup,
      column,
      ordinal,
    );
    const encryptedHeader = frame(compactStruct(header), context, aad);
    const sealedSize = encryptedHeader.length + levels + ciphertext.length;
    parts.push(encryptedHeader, levelBytes, ciphertext);
    if (dictionary) {
      dataOffset = sealedSize;
    }
    uncompressedSize += encryptedHeader.length + uncompressed;
    source.offset += size;
    if (!dictionary && trackPages) {
      pages.push({
        originalOffset,
        originalSize: source.offset - originalOffset,
        offset,
        size: sealedSize,
      });
    }
    offset += sealedSize;
  }
  if (page === 0) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Parquet column is missing a data page',
    );
  }
  return {
    bytes: Buffer.concat(parts, offset),
    dataOffset,
    uncompressedSize,
    pages,
  };
}

export function plainIndex(
  input: Buffer,
  offset: bigint | undefined,
  length: number | undefined,
  footer: number,
): Buffer | undefined {
  if (
    offset === undefined ||
    offset < 4n ||
    length === undefined ||
    !Number.isSafeInteger(length) ||
    length <= 0 ||
    offset + BigInt(length) > BigInt(footer)
  ) {
    return;
  }
  return input.subarray(Number(offset), Number(offset) + length);
}

export function rebaseOffsetIndex(
  input: Uint8Array,
  pages: readonly SealedPage[],
  rows: bigint,
  originalStart: number,
  sealedStart: number,
): Uint8Array | undefined {
  try {
    const source = reader(input);
    const index = readCompactStruct(source);
    const locations = wireList(index[OffsetIndexField.pageLocations]);
    if (
      source.offset !== input.length ||
      !locations ||
      locations.length !== pages.length ||
      wireStruct(locations[0])?.[PageLocationField.firstRowIndex] !== 0n
    ) {
      return;
    }
    let previousRow = -1n;
    for (const [i, page] of pages.entries()) {
      const entry = wireStruct(locations[i]);
      if (
        entry?.[PageLocationField.offset] !==
          BigInt(originalStart + page.originalOffset) ||
        entry[PageLocationField.compressedPageSize] !== page.originalSize ||
        page.size > maxParquetPageField ||
        typeof entry[PageLocationField.firstRowIndex] !== 'bigint' ||
        entry[PageLocationField.firstRowIndex] <= previousRow ||
        entry[PageLocationField.firstRowIndex] >= rows
      ) {
        return;
      }
      entry[PageLocationField.offset] = BigInt(sealedStart + page.offset);
      entry[PageLocationField.compressedPageSize] = page.size;
      previousRow = entry[PageLocationField.firstRowIndex];
    }
    return compactStruct(index);
  } catch {
    // Indexes are optional. The already sealed page data remains usable.
  }
}
