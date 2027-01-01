import { DictionaryPageHeaderField } from '../../thrift-fields.js';
import { IcebergError } from '../../../errors.js';
import { checkReadLimit } from '../../../io/read/limits.js';
import { parquetEncodingId as encodings } from '../../format.js';
import { wireStruct } from '../../thrift.js';
import { packPlainUtf8 } from '../encoding/dictionary.js';
import type { ColumnDictionary } from '../encoding/dictionary.js';
import { inflate, nonNegative, plain } from './data-page.js';
import type { ParquetPageDecoder } from './data-page.js';
import { isolateParquetPayload } from './body.js';
import { parquetUtf8Value } from '../values/index.js';

export function decodeDictionaryPage(
  header: unknown,
  body: Uint8Array,
  size: number,
  allowed: boolean,
  packText: boolean,
  { column, element, compressors, convert, maxValues }: ParquetPageDecoder,
  borrowed?: ArrayBufferLike,
): ColumnDictionary {
  const details = wireStruct(header);
  if (
    !allowed ||
    !details ||
    (details[DictionaryPageHeaderField.encoding] !== encodings.PLAIN &&
      details[DictionaryPageHeaderField.encoding] !==
        encodings.PLAIN_DICTIONARY)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet dictionary-page header',
    );
  }
  const count = nonNegative(
    details[DictionaryPageHeaderField.numValues],
    'dictionary value count',
  );
  checkReadLimit(
    count, maxValues, 'Parquet dictionary value count', 'values',
    'parquetPageValues',
  );
  const input = isolateParquetPayload(
    inflate(body, size, column, compressors), borrowed,
    column.type, true, convert === parquetUtf8Value,
  );
  const packed = packText ? packPlainUtf8(input, count) : undefined;
  if (packed) {
    return { packed };
  }
  const values = plain(input, count, column, element, packText);
  return {
    values: convert && !packText
      ? Array.from<unknown, unknown>(values, convert)
      : values,
  };
}
