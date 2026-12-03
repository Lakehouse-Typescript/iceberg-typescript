import { crc32 } from 'node:zlib';
import { writePlain } from '../../plain.js';
import type { DecodedArray, ParquetType } from '../../types.js';
import { ByteWriter } from '../pages/byte-writer.js';
import { writePageHeader } from '../pages/page-header.js';
import type { ColumnEncoder } from '../types.js';
import { maxParquetPageField } from '../../format.js';

export function writeDictionaryPage(
  writer: ByteWriter,
  column: ColumnEncoder,
  dictionary: DecodedArray,
  type: ParquetType,
): number | undefined {
  const body = new ByteWriter();
  writePlain(body, dictionary, type, column.element.type_length);
  const bytes = body.getBytes();
  if (bytes.length > column.maxDecodedPageBytes) {
    return;
  }
  const compressed = column.compressors[column.codec]?.(bytes) ?? bytes;
  if (compressed.length > maxParquetPageField) {
    return;
  }
  const start = writer.offset;
  writePageHeader(writer, {
    type: 'DICTIONARY_PAGE',
    uncompressedSize: bytes.length,
    compressedSize: compressed.length,
    valueCount: dictionary.length,
    checksum: crc32(compressed) | 0,
  });
  writer.appendBytes(compressed);
  return writer.offset - start - compressed.length + bytes.length;
}

export function constantIntegerColumn(
  values: DecodedArray,
): number | undefined {
  if (!(values instanceof Int32Array) || values.length < 2048) {
    return;
  }
  const last = values.length - 1;
  const first = values[0];
  if (first !== values[last]) {
    return;
  }
  for (let row = 1; row < last; row++) {
    if (values[row] !== first) {
      return;
    }
  }
  return first;
}

export function encodeConstantDictionaryPage(count: number): Uint8Array {
  const page = new ByteWriter(6);
  // The only dictionary index is zero. Match the hybrid encoder's single packed
  // group or RLE run.
  page.appendUint8(0);
  page.appendVarInt(count < 8 ? 3 : count * 2);
  return page.getBytes();
}
