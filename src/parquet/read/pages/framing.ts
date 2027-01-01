import { IcebergError } from '../../../errors.js';
import { checkReadLimit } from '../../../io/read/limits.js';
import { parquetPageTypeId } from '../../format.js';
import {
  DataPageHeaderField, DataPageHeaderV2Field, PageHeaderField,
} from '../../thrift-fields.js';
import { wireStruct, type WireStruct } from '../../thrift.js';
import { nonNegative } from './body.js';

export function dataPageHeader(
  header: WireStruct, remaining: number, maxValues: number,
) {
  const v2 = header[PageHeaderField.type] === parquetPageTypeId.DATA_PAGE_V2;
  const details = wireStruct(
    v2
      ? header[PageHeaderField.dataPageHeaderV2]
      : header[PageHeaderField.dataPageHeader],
  );
  if (!details) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Parquet data-page header');
  }
  const count = nonNegative(
    details[DataPageHeaderField.numValues],
    'page value count',
  );
  checkReadLimit(
    count, maxValues, 'Parquet page value count', 'values', 'parquetPageValues',
  );
  if (count > remaining) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected Parquet column row coverage',
    );
  }
  return { v2, details, count };
}

export function flatDataPageRows(
  header: WireStruct, remaining: number, maxValues: number,
): number {
  const { v2, details, count } = dataPageHeader(header, remaining, maxValues);
  if (v2 && details[DataPageHeaderV2Field.numRows] !== count) {
    throw new IcebergError(
      'CORRUPT_DATA', 'Unexpected Parquet column row coverage',
    );
  }
  return count;
}
