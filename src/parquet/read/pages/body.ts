import { requiredValue } from '../../../required-value.js';
import {
  DataPageHeaderField,
  DataPageHeaderV2Field,
} from '../../thrift-fields.js';
import { IcebergError } from '../../../errors.js';
import type { WireStruct } from '../../thrift.js';
import type { ColumnMetaData, Compressors, ParquetType } from '../../types.js';
import { ParquetReadCursor } from '../file/cursor.js';
import {
  readLevelsV1,
  readLevelsV2,
  type LevelValues,
} from '../encoding/levels.js';
import type { ParquetLevels } from './data-page.js';
import { decompressParquetValues } from '../values/index.js';
import { ownParquetRange } from '../file/ranges.js';
import { bytesPerKibibyte } from '../../../units/bytes.js';

export function nonNegative(value: unknown, label: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return value;
}

export function inflate(
  bytes: Uint8Array,
  size: number,
  column: ColumnMetaData,
  compressors: Compressors,
): Uint8Array {
  if (
    column.codec !== 'UNCOMPRESSED' &&
    column.codec !== 'SNAPPY' &&
    !compressors[column.codec]
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet compression codec ${column.codec}`,
    );
  }
  const output = decompressParquetValues(
    bytes,
    size,
    column.codec,
    compressors,
  );
  if (!output) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid decompressed Parquet page length',
    );
  }
  return output;
}

export function isolateParquetPayload(
  payload: Uint8Array,
  borrowed: ArrayBufferLike | undefined,
  type: ParquetType,
  plain: boolean,
  utf8: boolean,
): Uint8Array {
  if (payload.buffer !== borrowed) {
    return payload;
  }
  const exposesPayload = type === 'BYTE_ARRAY' ? !utf8
    : type === 'FIXED_LEN_BYTE_ARRAY' ||
      (plain && type !== 'BOOLEAN' && type !== 'INT96');
  // Raw values must own their bytes before the decoded page escapes.
  if (!exposesPayload) {
    return payload;
  }
  if (type === 'BYTE_ARRAY' && payload.length >= 64 * bytesPerKibibyte) {
    const copy = ownParquetRange(payload);
    return new Uint8Array(copy.buffer, copy.byteOffset, copy.byteLength);
  }
  return new Uint8Array(payload);
}

interface PagePayload {
  definitions: LevelValues | undefined;
  repetitions: LevelValues | undefined;
  payload: Uint8Array;
}

export function readPagePayloadV1(
  details: WireStruct,
  body: Uint8Array,
  size: number,
  count: number,
  levels: ParquetLevels,
  column: ColumnMetaData,
  compressors: Compressors,
): PagePayload {
  let definitions: LevelValues | undefined;
  let repetitions: LevelValues | undefined;
  const cursor = new ParquetReadCursor(
    inflate(body, size, column, compressors),
  );
  if (levels.repetition) {
    repetitions = readLevelsV1(
      cursor,
      count,
      levels.repetition,
      nonNegative(
        details[DataPageHeaderField.repetitionLevelEncoding],
        'repetition encoding',
      ),
    );
  }
  if (levels.definition) {
    definitions = readLevelsV1(
      cursor,
      count,
      levels.definition,
      nonNegative(
        details[DataPageHeaderField.definitionLevelEncoding],
        'definition encoding',
      ),
    );
  }
  const payload = cursor.take(cursor.remaining);
  return { definitions, repetitions, payload };
}

export function readPagePayloadV2(
  details: WireStruct,
  body: Uint8Array,
  size: number,
  count: number,
  levels: ParquetLevels,
  column: ColumnMetaData,
  compressors: Compressors,
): PagePayload {
  const repetitionLength = nonNegative(
    details[DataPageHeaderV2Field.repetitionLevelsByteLength],
    'repetition-level length',
  );
  const length =
    repetitionLength +
    nonNegative(
      details[DataPageHeaderV2Field.definitionLevelsByteLength],
      'definition-level length',
    );
  if (length > body.length || length > size) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet page levels');
  }
  const repetitions = readLevelsV2(
    body.subarray(0, repetitionLength),
    count,
    levels.repetition,
  );
  const definitions = readLevelsV2(
    body.subarray(repetitionLength, length),
    count,
    levels.definition,
  );
  const bytes = body.subarray(length);
  const plainSize = size - length;
  const payload =
    details[DataPageHeaderV2Field.isCompressed] === false ||
    (plainSize === 0 && bytes.length === 0)
      ? bytes
      : inflate(bytes, plainSize, column, compressors);
  if (payload.length !== plainSize) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet v2 value length');
  }
  return { definitions, repetitions, payload };
}

export function countPageRows(
  repetitions: LevelValues | undefined,
  count: number,
  maxLevel: number,
): number {
  let rows = count;
  if (repetitions) {
    rows = 0;
    for (let index = 0; index < repetitions.length; index++) {
      const level = requiredValue(
        repetitions[index],
        "countPageRows repetitions element",
      );
      if (level > maxLevel) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet repetition level',
        );
      }
      if (!level) {
        rows++;
      }
    }
  }
  return rows;
}

export function countPresentValues(
  definitions: LevelValues | undefined,
  count: number,
  maxLevel: number,
): number {
  let present = count;
  if (definitions) {
    present = 0;
    if (maxLevel === 1) {
      for (let index = 0; index < definitions.length; index++) {
        present += requiredValue(
          definitions[index],
          "countPresentValues definitions element",
        );
      }
    } else {
      for (let index = 0; index < definitions.length; index++) {
        const level = requiredValue(
          definitions[index],
          "countPresentValues definitions element",
        );
        if (level > maxLevel) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Invalid Parquet definition level',
          );
        }
        if (level === maxLevel) {
          present++;
        }
      }
    }
  }
  return present;
}
