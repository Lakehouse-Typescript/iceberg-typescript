import { IcebergError } from '../../../errors.js';
import { crc32 } from 'node:zlib';
import { ByteWriter } from './byte-writer.js';
import { writeLengthPrefixedRle } from '../../hybrid-encoding.js';
import { encodePackedValues } from './packed-page.js';
import { writeDefinitionLevels } from '../column/definition-levels.js';
import type { DataPageWrite } from './packed-page.js';
import { writePageHeader } from './page-header.js';
import { writePlain } from '../../plain.js';
import { writeDictionaryIndices } from '../encoding/dictionary.js';
import { maxParquetPageField } from '../../format.js';
import { checkParquetPageLimit } from './page-limits.js';

export function writeDataPageV1({
  writer,
  column,
  type,
  encoding,
  pageData,
  prepared,
  span,
  values,
}: DataPageWrite): number {
  const {
    repetitionLevels,
    maxDefinitionLevel,
    maxRepetitionLevel,
  } = pageData;
  const { element, codec, compressors } = column;
  const plain = new ByteWriter();
  if (maxRepetitionLevel) {
    writeLengthPrefixedRle(
      plain,
      repetitionLevels,
      Math.ceil(Math.log2(maxRepetitionLevel + 1)),
      span.start,
      span.end,
    );
  }
  writeDefinitionLevels(plain, pageData, span, true);

  if (prepared) {
    if (plain.offset) {
      plain.appendBytes(prepared);
    }
  } else {
    const present = maxDefinitionLevel
      ? values.filter((value) => value != null)
      : values;
    switch (encoding) {
      case 'RLE_DICTIONARY': {
        writeDictionaryIndices(plain, present);
        break;
      }
      case 'RLE':
        writeLengthPrefixedRle(plain, present, 1);
        break;
      case 'PLAIN':
        writePlain(plain, present, type, element.type_length);
        break;
      case 'BYTE_STREAM_SPLIT':
      case 'DELTA_BINARY_PACKED':
      case 'DELTA_LENGTH_BYTE_ARRAY':
      case 'DELTA_BYTE_ARRAY':
        plain.appendBytes(
          encodePackedValues(present, type, element.type_length, encoding),
        );
        break;
      default:
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          `Unsupported Parquet v1 page encoding ${encoding}`,
        );
    }
  }

  // V1 compresses the levels and values together.
  const input = prepared && !plain.offset ? prepared : plain.getBytes();
  checkParquetPageLimit(
    input.length, column.maxDecodedPageBytes, 'decoded bytes',
    column.columnName,
  );
  const compressed = compressors[codec]?.(input) ?? input;
  checkParquetPageLimit(
    compressed.length, maxParquetPageField, 'stored bytes', column.columnName,
  );
  const start = writer.offset;
  writePageHeader(writer, {
    type: 'DATA_PAGE',
    uncompressedSize: input.length,
    compressedSize: compressed.length,
    valueCount: span.end - span.start,
    encoding,
    checksum: crc32(compressed) | 0,
  });
  const headerSize = writer.offset - start;
  writer.appendBytes(compressed);
  return headerSize + input.length;
}
