import type { Encoding } from '../../types.js';
import type { ByteWriter as Writer } from './byte-writer.js';
import {
  maxParquetPageField, parquetEncodingId, parquetPageTypeId,
} from '../../format.js';
import { IcebergError } from '../../../errors.js';
import { checkWriteLimit } from '../../../io/read/limits.js';

type PageHeader = {
  uncompressedSize: number;
  compressedSize: number;
  checksum: number;
  valueCount: number;
} & (
  | { type: 'DATA_PAGE'; encoding: Encoding }
  | { type: 'DICTIONARY_PAGE' }
  | {
      type: 'DATA_PAGE_V2';
      encoding: Encoding;
      nullCount: number;
      rowCount: number;
      definitionLength: number;
      repetitionLength: number;
      uncompressed?: true;
    }
);

function checkPageField(value: number, name: string, unit: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new IcebergError('INTERNAL_ERROR', `Invalid Parquet ${name}`);
  }
  if (value > maxParquetPageField) {
    checkWriteLimit(value, maxParquetPageField, `Parquet ${name}`, unit);
  }
}

export function writePageHeader(writer: Writer, header: PageHeader): void {
  checkPageField(header.uncompressedSize, 'uncompressed page size', 'bytes');
  checkPageField(header.compressedSize, 'compressed page size', 'bytes');
  checkPageField(header.valueCount, 'page value count', 'values');
  if (header.type === 'DATA_PAGE_V2') {
    checkPageField(header.nullCount, 'page null count', 'values');
    checkPageField(header.rowCount, 'page row count', 'rows');
    checkPageField(header.definitionLength, 'definition levels size', 'bytes');
    checkPageField(header.repetitionLength, 'repetition levels size', 'bytes');
  }
  writer.appendCompactIntField(parquetPageTypeId[header.type]);
  writer.appendCompactIntField(header.uncompressedSize);
  writer.appendCompactIntField(header.compressedSize);
  writer.appendCompactIntField(header.checksum);
  if (header.type === 'DATA_PAGE') {
    writer.appendUint8(0x1c); // PageHeader field 5.
    writer.appendCompactIntField(header.valueCount);
    writer.appendCompactIntField(parquetEncodingId[header.encoding]);
    writer.appendCompactIntField(parquetEncodingId.RLE);
    writer.appendCompactIntField(parquetEncodingId.RLE);
  } else if (header.type === 'DICTIONARY_PAGE') {
    writer.appendUint8(0x3c); // PageHeader field 7.
    writer.appendCompactIntField(header.valueCount);
    writer.appendCompactIntField(parquetEncodingId.PLAIN);
  } else {
    writer.appendUint8(0x4c); // PageHeader field 8.
    writer.appendCompactIntField(header.valueCount);
    writer.appendCompactIntField(header.nullCount);
    writer.appendCompactIntField(header.rowCount);
    writer.appendCompactIntField(parquetEncodingId[header.encoding]);
    writer.appendCompactIntField(header.definitionLength);
    writer.appendCompactIntField(header.repetitionLength);
    if (header.uncompressed) {
      writer.appendUint8(0x12); // Field ID delta of one, compact false.
    }
  }
  writer.appendUint8(0); // End of the nested page header.
  writer.appendUint8(0); // End of PageHeader.
}
