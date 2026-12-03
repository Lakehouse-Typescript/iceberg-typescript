import type { Field, IcebergType } from '../../../metadata/index.js';
import { IcebergError } from '../../../errors.js';
import type { ColumnData as ParquetChunk } from '../../types.js';
import { lowerBound } from '../../../values/binary-search.js';
import type { ParquetReadColumn } from '../values/rows.js';

export type ParquetValueReader = (value: unknown) => unknown;

export function parquetChunkColumn(
  field: Field,
  pages: readonly ParquetChunk[] | undefined,
  read: ParquetValueReader,
  start: number,
  end: number,
  missing: boolean,
): ParquetReadColumn {
  if (!pages?.length) {
    return { field, read: () => read(undefined), missing };
  }
  const firstPage = firstParquetPage(pages, start);
  return {
    field,
    pages,
    firstPage,
    read: parquetColumnReader(pages, firstPage, start, end, read),
  };
}

export function checkedParquetValue(field: Field, value: unknown): unknown {
  if (value == null && field.required) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Missing required field ${field.name} (ID ${field.id})`,
    );
  }
  return value;
}

const checkedParquetIntegerArrays = new WeakMap<unknown[], boolean>();
const checkedNullableParquetIntegerArrays = new WeakMap<unknown[], boolean>();

function canonicalParquetIntegerArray(
  values: unknown[],
  allowNull: boolean,
): boolean {
  const cache = allowNull
    ? checkedNullableParquetIntegerArrays
    : checkedParquetIntegerArrays;
  const checked = cache.get(values);
  if (checked !== undefined) {
    return checked;
  }
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (typeof value !== 'number' || (value | 0) !== value) {
      if (allowNull && value === null) {
        continue;
      }
      cache.set(values, false);
      return false;
    }
  }
  cache.set(values, true);
  return true;
}

type IntegerArrayCheck = 'required' | 'nullable';

function canonicalNumericPage(
  type: IcebergType,
  values: ParquetChunk['columnData'],
  integerArrays?: IntegerArrayCheck,
): boolean {
  switch (type) {
    case 'int':
    case 'date':
      return (
        values instanceof Int32Array ||
        (integerArrays !== undefined &&
          Array.isArray(values) &&
          canonicalParquetIntegerArray(
            values,
            type === 'int' && integerArrays === 'nullable',
          ))
      );
    case 'long':
      return values instanceof BigInt64Array;
    case 'float':
      return values instanceof Float32Array;
    case 'double':
      return values instanceof Float64Array || values instanceof Float32Array;
    default:
      return false;
  }
}

export function canonicalParquetSpan(
  type: IcebergType,
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  firstPage: number,
  integerArrays?: IntegerArrayCheck,
  nullable = false,
): boolean {
  if (typeof type !== 'string') {
    return false;
  }
  // A complete span of checked values can be copied without scalar conversion.
  let covered = start;
  for (let i = firstPage; covered < end; i++) {
    const page = pages[i];
    if (
      !page ||
      page.rowStart > covered ||
      page.rowEnd <= covered ||
      (page.packedInt32 && !integerArrays) ||
      (page.packedUtf8?.length ?? page.packedInt32?.length ??
        page.columnData.length) !==
        page.rowEnd - page.rowStart ||
      !((page.decodedPrimitive === type && (!page.hasNulls || nullable)) ||
        (type === 'int' && integerArrays === 'nullable' &&
          page.packedInt32 !== undefined) ||
        (type === 'string'
          ? page.decodedStrings || (nullable && page.utf8)
          : canonicalNumericPage(type, page.columnData, integerArrays)))
    ) {
      return false;
    }
    covered = page.rowEnd;
  }
  return true;
}

export function parquetPageAt(
  pages: readonly ParquetChunk[],
  index: number,
): ParquetChunk {
  const page = pages[index];
  if (!page) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Parquet column page');
  }
  return page;
}

export function parquetPointReader(
  field: Field,
  read: (row: number) => unknown,
  pages: readonly ParquetChunk[] | undefined,
  firstPage: number | undefined,
  start: number,
  end: number,
): (row: number) => unknown {
  if (
    !pages ||
    firstPage === undefined ||
    !canonicalParquetSpan(
      field.type, pages, start, end, firstPage, undefined, !field.required,
    )
  ) {
    return (row) => checkedParquetValue(field, read(row));
  }
  if (pages.length === 1) {
    const { columnData, rowStart } = parquetPageAt(pages, 0);
    return (row) => columnData[row - rowStart];
  }
  let index = firstPage;
  let { columnData, rowStart, rowEnd } = parquetPageAt(pages, index);
  return (row) => {
    while (rowEnd <= row) {
      ({ columnData, rowStart, rowEnd } = parquetPageAt(pages, ++index));
    }
    return columnData[row - rowStart];
  };
}

export function firstParquetPage(
  pages: readonly ParquetChunk[],
  start: number,
): number {
  return parquetPageAt(pages, 0).rowEnd > start
    ? 0
    : lowerBound(pages.length, (index) =>
        parquetPageAt(pages, index).rowEnd <= start ? -1 : 0,
      );
}

export function parquetColumnReader(
  pages: readonly ParquetChunk[],
  firstPage: number,
  start: number,
  end: number,
  convert: ParquetValueReader,
): (row: number) => unknown {
  const first = parquetPageAt(pages, 0);
  if (pages.length === 1 && first.rowStart <= start && first.rowEnd >= end) {
    if (first.packedUtf8List) {
      let values: ParquetChunk['columnData'] | undefined;
      return (row) =>
        convert((values ??= first.columnData)[row - first.rowStart]);
    }
    return (row) => convert(first.columnData[row - first.rowStart]);
  }
  let index = firstPage;
  let materializedList:
    { page: ParquetChunk; values: ParquetChunk['columnData'] } | undefined;
  return (row) => {
    let page = pages[index];
    while (page && page.rowEnd <= row) {
      page = pages[++index];
    }
    if (page?.packedUtf8List && page.rowStart <= row) {
      if (materializedList?.page !== page) {
        materializedList = { page, values: page.columnData };
      }
      return convert(materializedList.values[row - page.rowStart]);
    }
    return convert(
      page && page.rowStart <= row
        ? page.columnData[row - page.rowStart]
        : undefined,
    );
  };
}
