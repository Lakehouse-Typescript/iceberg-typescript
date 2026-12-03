import { IcebergError } from '../../errors.js';

export const writeFileFormat = Object.freeze({
  avro: 'AVRO',
  parquet: 'PARQUET',
  orc: 'ORC',
});

export type WriteFormat = keyof typeof writeFileFormat;
export type DataFormat = (typeof writeFileFormat)[WriteFormat];
export type FileFormat = DataFormat | 'PUFFIN';

const dataFormats: ReadonlyMap<string, DataFormat> = new Map(
  Object.values(writeFileFormat).map((format) => [format, format]),
);

export function isWriteFormat(format: unknown): format is WriteFormat {
  return typeof format === 'string' && Object.hasOwn(writeFileFormat, format);
}

export function isDataFormat(format: string): format is DataFormat {
  return dataFormats.has(format);
}

export function isFileFormat(format: string): format is FileFormat {
  return isDataFormat(format) || format === 'PUFFIN';
}

export function manifestFileFormat(value: string): FileFormat {
  const known = dataFormats.get(value);
  if (known) {
    return known;
  }
  const format = value.toUpperCase();
  if (format === 'PUFFIN') {
    return 'PUFFIN';
  }
  const normalized = dataFormats.get(format);
  if (!normalized) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE', `Unsupported file format ${format}`,
    );
  }
  return normalized;
}
